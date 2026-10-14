// 后端 API 响应类型定义（接口面已冻结，见 README / docs）。

// GET /v1/operator/status：节点运行状态（单机模式可能有 mode）。
export interface OperatorStatus {
  nodeId: string;
  state: string;
  leaderId?: string;
  term: number;
  commitIndex: number;
  lastIndex: number;
  snapIndex?: number;
  mode?: string;
}

// GET /healthz：健康检查。
export interface HealthInfo {
  status: string;
  node?: string;
}

// POST /v1/auth/login：登录成功返回 token。
export interface LoginResp {
  token: string;
  expiresAt?: string;
}

// GET /v1/namespace/list：命名空间列表（public 为隐式内置项）。
export interface NamespaceInfo {
  namespace: string;
  name: string;
  description?: string;
  implicit?: boolean;
  createdAt?: string;
}
export interface NamespaceListResp {
  count: number;
  items: NamespaceInfo[];
}

// GET /v1/ns/service/list：服务名列表（需前端自行排序）。
export interface ServiceListResp {
  count: number;
  services: string[];
}

// GET /v1/ns/instance/list：服务实例列表（已按 ip 排序）。
export interface InstanceInfo {
  ip: string;
  port: number;
  weight: number;
  healthy: boolean;
  metadata?: Record<string, string>;
  registeredAt?: string;
}
export interface InstanceListResp {
  namespace: string;
  service: string;
  count: number;
  healthyCount: number;
  instances: InstanceInfo[];
}

// GET /v1/cs/config/list：配置列表。
export interface ConfigItem {
  namespace: string;
  group: string;
  dataId: string;
  digest?: string;
  updatedAt?: string;
}
export interface ConfigListResp {
  count: number;
  items: ConfigItem[];
}

// GET /v1/cs/config：配置详情（gray 为可选灰度信息）。
export interface GrayInfo {
  content: string;
  digest?: string;
  whitelist?: string[];
}
export interface ConfigDetail {
  namespace: string;
  group: string;
  dataId: string;
  content: string;
  digest?: string;
  format?: string;
  updatedAt?: string;
  gray?: GrayInfo;
}

// GET /v1/cs/config/history：配置历史版本（新→旧）。
export interface ConfigHistoryItem {
  version: number;
  type: "publish" | "delete";
  digest?: string;
  format?: string;
  updatedAt?: string;
}
export interface ConfigHistoryResp {
  count: number;
  items: ConfigHistoryItem[];
}

// GET /v1/operator/subscriptions：订阅关系推送表。
export interface SubClient {
  id: string;
  remoteIP?: string;
}
export interface ConfigSubscription {
  namespace: string;
  group: string;
  dataId: string;
  clients: SubClient[];
}
export interface ServiceSubscription {
  namespace: string;
  serviceName: string;
  clients: SubClient[];
}
export interface SubscriptionsResp {
  configCount: number;
  serviceCount: number;
  configs: ConfigSubscription[];
  services: ServiceSubscription[];
}
