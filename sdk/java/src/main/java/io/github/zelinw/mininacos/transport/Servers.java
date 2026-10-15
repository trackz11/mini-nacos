package io.github.zelinw.mininacos.transport;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 多服务端地址轮换器：当前地址失败后由调用方 {@link #rotate()} 切到下一个（环形）。
 * 对应 Go SDK transport.Servers。
 */
public final class Servers {

    private final ReentrantLock lock = new ReentrantLock();
    private final List<String> addrs;
    private int cur;

    /** primary 恒在首位；backups 过滤空白项后追加，至少保留 primary。 */
    public Servers(String primary, String... backups) {
        List<String> list = new ArrayList<>(1 + backups.length);
        list.add(primary);
        for (String a : backups) {
            if (a != null && !a.isBlank()) {
                list.add(a);
            }
        }
        this.addrs = List.copyOf(list);
    }

    /** 当前地址。 */
    public String current() {
        lock.lock();
        try {
            return addrs.get(cur);
        } finally {
            lock.unlock();
        }
    }

    /** 前进到下一个地址（环形），返回新的当前地址。 */
    public String rotate() {
        lock.lock();
        try {
            cur = (cur + 1) % addrs.size();
            return addrs.get(cur);
        } finally {
            lock.unlock();
        }
    }

    /** 地址个数。 */
    public int size() {
        return addrs.size();
    }
}
