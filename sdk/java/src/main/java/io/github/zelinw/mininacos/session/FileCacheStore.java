package io.github.zelinw.mininacos.session;

import io.github.zelinw.mininacos.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * CacheStore 的单文件实现：{dir}/mininacos-failover.json。
 * 语义规格完全对齐 Go SDK sdk/mininacos/failover.go 的 fileCacheStore：
 *
 * <ul>
 *   <li>构造时创建目录（快照含配置内容，按敏感数据对待，POSIX 下权限尽力 0700/0600，
 *       不支持时退化为普通创建）；</li>
 *   <li>load：无文件/损坏返回 empty（损坏仅记日志，不阻断启动）；</li>
 *   <li>save：500ms 防抖（窗口内多次变更合并为一次落盘，Close 时强制 flush）；
 *       原子写 tmp + Files.move(ATOMIC_MOVE)，失败仅记日志；</li>
 *   <li>线程安全；save/close 绝不抛异常（容灾路径不影响在线链路）。</li>
 * </ul>
 */
public final class FileCacheStore implements CacheStore {

    private static final Logger log = LoggerFactory.getLogger(FileCacheStore.class);

    /** 快照文件名（design-m8 §1.2）。 */
    static final String SNAPSHOT_FILE = "mininacos-failover.json";

    /** 落盘防抖窗口：距上次落盘不足该时长时合并到定时落盘（有界）。 */
    static final long SAVE_DEBOUNCE_MILLIS = 500;

    private static final Set<PosixFilePermission> DIR_PERMS =
            PosixFilePermissions.fromString("rwx------"); // 0700
    private static final Set<PosixFilePermission> FILE_PERMS =
            PosixFilePermissions.fromString("rw-------"); // 0600

    private final Path path;

    /** 全部防抖状态由一把锁保护（对应 Go fileCacheStore.mu）。 */
    private final ReentrantLock lock = new ReentrantLock();
    private Snapshot pending;         // 最近一次 Save 的快照（含未落盘变更）
    private boolean dirty;            // pending 是否尚未落盘
    private long lastWriteNanos;      // 上次成功落盘时刻（防抖基准，单调时钟）
    private ScheduledFuture<?> timer; // 防抖定时器；null = 无待定落盘

    /** 防抖定时用的单线程守护调度器（对应 Go time.AfterFunc）。 */
    private final ScheduledExecutorService scheduler;

    /** 构造指向 {dir}/mininacos-failover.json 的存取器；目录不存在时创建，失败仅记日志。 */
    public FileCacheStore(Path dir) {
        try {
            Files.createDirectories(dir);
            trySetPosixDirPermissions(dir); // 尽力 0700：快照含配置内容，按敏感数据对待
        } catch (Exception e) {
            log.warn("mininacos: failover cache mkdir {}: {}", dir, e.toString());
        }
        this.path = dir.resolve(SNAPSHOT_FILE);
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "mininacos-failover-flush");
            t.setDaemon(true);
            return t;
        });
        executor.setRemoveOnCancelPolicy(true);
        this.scheduler = executor;
        // 初始即视为「防抖窗口已过」：首次 save 立即落盘（照 Go 零值 lastWrite 语义）
        this.lastWriteNanos = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(SAVE_DEBOUNCE_MILLIS);
    }

    /** 读取快照：无文件返回 empty；损坏仅记日志返回 empty，不阻断启动（§1.2）。 */
    @Override
    public Optional<Snapshot> load() {
        final byte[] data;
        try {
            data = Files.readAllBytes(path);
        } catch (NoSuchFileException | FileNotFoundException e) {
            return Optional.empty(); // 无文件：正常情形（照 Go ErrNotExist 不记日志）
        } catch (IOException e) {
            log.warn("mininacos: failover cache read {}: {}", path, e.toString());
            return Optional.empty();
        }
        try {
            return Optional.ofNullable(Json.MAPPER.readValue(data, Snapshot.class));
        } catch (IOException e) {
            log.warn("mininacos: failover cache {} corrupted, ignored: {}", path, e.toString());
            return Optional.empty();
        }
    }

    /**
     * 记录最新快照并按防抖策略落盘：距上次落盘超过防抖窗口立即写，
     * 否则合并到定时落盘（最迟一个窗口内，有界）。绝不抛异常。
     */
    @Override
    public void save(Snapshot snapshot) {
        try {
            lock.lock();
            try {
                pending = snapshot;
                dirty = true;
                long delayMillis = SAVE_DEBOUNCE_MILLIS
                        - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastWriteNanos);
                if (delayMillis > 0) {
                    if (timer == null) { // 已有定时器则沿用，变更自动合并
                        timer = scheduler.schedule(this::flushOnTimer, delayMillis, TimeUnit.MILLISECONDS);
                    }
                    return;
                }
                flushLocked();
            } finally {
                lock.unlock();
            }
        } catch (Throwable t) { // 容灾路径绝不影响在线链路：save 绝不抛
            log.warn("mininacos: failover cache save: {}", t.toString());
        }
    }

    /** 落盘防抖窗口内未写的最后变更并停定时器；Client.close 时调用。幂等，绝不抛。 */
    @Override
    public void close() {
        try {
            lock.lock();
            try {
                if (timer != null) {
                    timer.cancel(false);
                    timer = null;
                }
                if (dirty) {
                    flushLocked();
                }
                scheduler.shutdownNow(); // 停定时器线程；重复调用为空操作（幂等）
            } finally {
                lock.unlock();
            }
        } catch (Throwable t) { // close 绝不抛
            log.warn("mininacos: failover cache close: {}", t.toString());
        }
    }

    // ---- 内部实现 ----

    /** 防抖窗口到点：仍有未落盘变更则落盘（运行在 flush 调度线程）。 */
    private void flushOnTimer() {
        lock.lock();
        try {
            timer = null;
            if (dirty) {
                flushLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * 原子落盘 pending 快照：写 path.tmp（POSIX 下尽力 0600）→ ATOMIC_MOVE 到位
     * （文件系统不支持时退回普通 move）；失败仅记日志。调用方须持有锁。
     */
    private void flushLocked() {
        lastWriteNanos = System.nanoTime();
        dirty = false;
        final byte[] data;
        try {
            data = Json.MAPPER.writeValueAsBytes(pending);
        } catch (Exception e) {
            log.warn("mininacos: failover cache marshal: {}", e.toString());
            return;
        }
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        try {
            writeTmp(tmp, data);
        } catch (IOException e) {
            log.warn("mininacos: failover cache write {}: {}", tmp, e.toString());
            return;
        }
        try {
            try {
                Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING); // 退回普通 move
            }
        } catch (IOException e) {
            log.warn("mininacos: failover cache rename {}: {}", path, e.toString());
            try {
                Files.deleteIfExists(tmp); // 照 Go：rename 失败清理残留 tmp
            } catch (IOException cleanup) {
                // 清理失败不影响主流程
            }
        }
    }

    /** 写临时文件；POSIX 下尽力 0600，不支持时退化为普通写入。 */
    private static void writeTmp(Path tmp, byte[] data) throws IOException {
        try {
            FileAttribute<Set<PosixFilePermission>> attrs =
                    PosixFilePermissions.asFileAttribute(FILE_PERMS);
            try (SeekableByteChannel ch = Files.newByteChannel(tmp,
                    EnumSet.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                            StandardOpenOption.TRUNCATE_EXISTING),
                    attrs)) {
                ch.write(ByteBuffer.wrap(data));
            }
        } catch (UnsupportedOperationException e) {
            // 非 POSIX 文件系统（如 Windows）：退化为普通写入
            Files.write(tmp, data, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        }
    }

    /** 尽力把目录权限收紧为 0700；非 POSIX 或设置失败时静默忽略（退化为默认权限）。 */
    private static void trySetPosixDirPermissions(Path dir) {
        try {
            Files.setPosixFilePermissions(dir, DIR_PERMS);
        } catch (UnsupportedOperationException | IOException e) {
            // 尽力而为
        }
    }
}
