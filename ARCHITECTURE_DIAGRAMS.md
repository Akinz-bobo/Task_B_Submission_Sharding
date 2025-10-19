# 🏗️ Sharded Data Service - Mermaid Architecture Diagrams

## 📋 Table of Contents
1. [System Overview](#system-overview)
2. [Core Architecture](#core-architecture)
3. [Data Flow](#data-flow)
4. [Kubernetes Deployment](#kubernetes-deployment)
5. [Monitoring Architecture](#monitoring-architecture)
6. [Security Architecture](#security-architecture)

---

## 🎯 System Overview

```mermaid
graph TB
    subgraph "Client Layer"
        C1[Web Applications]
        C2[Mobile Apps]
        C3[API Clients]
    end
    
    subgraph "Load Balancer"
        LB[Kubernetes Service<br/>LoadBalancer]
    end
    
    subgraph "Application Layer"
        A1[FastAPI Pod 1]
        A2[FastAPI Pod 2]
        A3[FastAPI Pod 3]
    end
    
    subgraph "Sharding Engine"
        SE[MD5 Hash Calculator<br/>shard_id = hash % N]
    end
    
    subgraph "Data Shards"
        S0[Shard 0<br/>In-Memory Dict]
        S1[Shard 1<br/>In-Memory Dict]
        S2[Shard 2<br/>In-Memory Dict]
        S3[Shard 3<br/>In-Memory Dict]
    end
    
    subgraph "Monitoring"
        P[Prometheus]
        G[Grafana]
    end
    
    C1 --> LB
    C2 --> LB
    C3 --> LB
    
    LB --> A1
    LB --> A2
    LB --> A3
    
    A1 --> SE
    A2 --> SE
    A3 --> SE
    
    SE --> S0
    SE --> S1
    SE --> S2
    SE --> S3
    
    A1 --> P
    A2 --> P
    A3 --> P
    P --> G
```

---

## 🏗️ Core Architecture

```mermaid
graph TB
    subgraph "FastAPI Application"
        subgraph "Middleware Stack"
            M1["Rate Limiter<br/>100 req/min"]
            M2["Security Headers<br/>HSTS, CSP, etc."]
            M3["Request ID<br/>Generation"]
            M4["Content-Type<br/>Validation"]
        end
        
        subgraph "Router Layer"
            R1["POST /store<br/>Store Data"]
            R2["GET /user/ID<br/>Lookup User"]
            R3["GET /shard/ID<br/>Shard Inspect"]
            R4["GET /health<br/>Health Check"]
            R5["GET /metrics<br/>Prometheus"]
        end
    end
    
    subgraph "Core Business Logic"
        subgraph "Sharding Engine"
            SE1["Hash Calculator<br/>MD5-based"]
            SE2["Shard Manager<br/>Thread-Safe"]
            SE3["Resource Monitor<br/>Memory/Limits"]
        end
        
        subgraph "Data Models"
            DM1["StoreRequest<br/>Validation"]
            DM2["StoreResponse<br/>Success/Error"]
            DM3["UserLookup<br/>Response"]
            DM4["SystemStats<br/>Metrics"]
        end
    end
    
    subgraph "Data Storage"
        subgraph "Shard 0"
            S0D["Dict Storage"]
            S0L["RLock"]
            S0M["Metrics"]
        end
        
        subgraph "Shard 1"
            S1D["Dict Storage"]
            S1L["RLock"]
            S1M["Metrics"]
        end
        
        subgraph "Shard N"
            SND["Dict Storage"]
            SNL["RLock"]
            SNM["Metrics"]
        end
    end
    
    M1 --> M2
    M2 --> M3
    M3 --> M4
    M4 --> R1
    M4 --> R2
    M4 --> R3
    M4 --> R4
    M4 --> R5
    
    R1 --> SE1
    R2 --> SE1
    R3 --> SE2
    
    SE1 --> DM1
    SE1 --> DM2
    SE2 --> DM3
    SE2 --> DM4
    
    SE1 --> S0D
    SE1 --> S1D
    SE1 --> SND
    
    SE2 --> SE3
```

---

## 🔄 Data Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant LB as Load Balancer
    participant API as FastAPI App
    participant MW as Middleware
    participant SE as Sharding Engine
    participant S2 as Shard 2
    participant M as Metrics
    
    C->>LB: POST /store<br/>userId: user@co.com, data: object
    LB->>API: Route to Pod
    
    API->>MW: Request Processing
    MW->>MW: Rate Limit Check (100/min)
    MW->>MW: Content-Type Validation
    MW->>MW: Generate Request ID
    MW->>MW: Add Security Headers
    
    MW->>SE: Process Store Request
    SE->>SE: Calculate MD5 Hash<br/>hash("user@co.com")
    SE->>SE: Determine Shard<br/>shard_id = hash % 4 = 2
    
    SE->>S2: Store Data in Shard 2
    S2->>S2: Acquire Lock
    S2->>S2: Store in Dictionary
    S2->>S2: Update Metrics
    S2->>S2: Release Lock
    S2->>SE: Success Response
    
    SE->>M: Update Prometheus Metrics
    M->>M: Increment Counters<br/>Record Latency
    
    SE->>API: Return Success Response
    API->>C: success: true, shard_id: 2
    
    Note over C,M: Lookup Flow
    C->>LB: GET /user/user@co.com
    LB->>API: Route to Pod
    API->>SE: Lookup Request
    SE->>SE: Calculate Shard (same logic)
    SE->>S2: Retrieve from Shard 2
    S2->>SE: Return User Data
    SE->>API: User Found Response
    API->>C: found: true, data: object
```

---

## ☸️ Kubernetes Deployment

```mermaid
graph TB
    subgraph "Kubernetes Cluster"
        subgraph "Namespace: sharded-service"
            subgraph "Ingress Layer"
                ING[Ingress Controller<br/>nginx/traefik]
                LB[LoadBalancer Service<br/>External Access]
            end
            
            subgraph "Service Layer"
                SVC[ClusterIP Service<br/>sharded-service:8080]
                MON_SVC[Monitoring Services<br/>Prometheus:9090<br/>Grafana:3000]
            end
            
            subgraph "Deployment Layer"
                subgraph "App Deployment"
                    POD1[Pod 1<br/>sharded-service:latest<br/>CPU: 250m, MEM: 256Mi]
                    POD2[Pod 2<br/>sharded-service:latest<br/>CPU: 250m, MEM: 256Mi]
                    POD3[Pod 3<br/>sharded-service:latest<br/>CPU: 250m, MEM: 256Mi]
                end
                
                subgraph "Monitoring Deployment"
                    PROM[Prometheus Pod<br/>Metrics Collection]
                    GRAF[Grafana Pod<br/>Dashboards]
                end
            end
            
            subgraph "Configuration Layer"
                CM[ConfigMap<br/>App Configuration]
                SEC[Secrets<br/>TLS Certificates]
                NP[NetworkPolicy<br/>Security Rules]
            end
            
            subgraph "Scaling Layer"
                HPA[HorizontalPodAutoscaler<br/>Min: 2, Max: 10<br/>CPU: 70%, MEM: 80%]
                SM[ServiceMonitor<br/>Prometheus Discovery]
            end
        end
        
        subgraph "Cluster Resources"
            RBAC[RBAC<br/>Service Accounts<br/>Permissions]
            SC[StorageClass<br/>Persistent Volumes]
        end
    end
    
    ING --> LB
    LB --> SVC
    SVC --> POD1
    SVC --> POD2
    SVC --> POD3
    
    MON_SVC --> PROM
    MON_SVC --> GRAF
    
    POD1 --> CM
    POD2 --> CM
    POD3 --> CM
    
    HPA --> POD1
    HPA --> POD2
    HPA --> POD3
    
    PROM --> SM
    SM --> POD1
    SM --> POD2
    SM --> POD3
```

---

## 📊 Monitoring Architecture

```mermaid
graph TB
    subgraph "Application Layer"
        APP1[FastAPI Pod 1<br/>/metrics endpoint]
        APP2[FastAPI Pod 2<br/>/metrics endpoint]
        APP3[FastAPI Pod 3<br/>/metrics endpoint]
    end
    
    subgraph "Metrics Collection"
        subgraph "Prometheus Server"
            PROM[Prometheus<br/>Scraper & Storage]
            RULES[Alert Rules<br/>- High Error Rate<br/>- Shard Imbalance<br/>- Memory Usage]
        end
        
        subgraph "Service Discovery"
            SD[ServiceMonitor<br/>Auto-discovery<br/>Target Selection]
        end
    end
    
    subgraph "Visualization"
        subgraph "Grafana Dashboards"
            DASH1[Service Overview<br/>- Success Rate<br/>- Request Volume<br/>- Response Time]
            DASH2[Shard Analytics<br/>- User Distribution<br/>- Shard Balance<br/>- Memory Usage]
            DASH3[Performance Metrics<br/>- Latency Percentiles<br/>- Throughput<br/>- Error Rates]
        end
    end
    
    subgraph "Alerting"
        AM[AlertManager<br/>Route & Notify]
        SLACK[Slack Notifications]
        EMAIL[Email Alerts]
        PD[PagerDuty Integration]
    end
    
    subgraph "Metrics Types"
        subgraph "HTTP Metrics"
            HTTP1[http_requests_total<br/>Counter by endpoint/status]
            HTTP2[http_request_duration_seconds<br/>Histogram of latency]
        end
        
        subgraph "Shard Metrics"
            SHARD1[shard_user_count<br/>Gauge per shard]
            SHARD2[shard_request_count_total<br/>Counter per shard]
            SHARD3[memory_usage_bytes<br/>Gauge by component]
        end
        
        subgraph "System Metrics"
            SYS1[system_uptime_seconds<br/>Gauge]
            SYS2[active_connections<br/>Gauge]
        end
    end
    
    APP1 --> SD
    APP2 --> SD
    APP3 --> SD
    
    SD --> PROM
    PROM --> RULES
    
    PROM --> DASH1
    PROM --> DASH2
    PROM --> DASH3
    
    RULES --> AM
    AM --> SLACK
    AM --> EMAIL
    AM --> PD
    
    APP1 --> HTTP1
    APP1 --> HTTP2
    APP1 --> SHARD1
    APP1 --> SHARD2
    APP1 --> SHARD3
    APP1 --> SYS1
    APP1 --> SYS2
```

---

## 🔒 Security Architecture

```mermaid
graph TB
    subgraph "Network Security"
        subgraph "Ingress Security"
            TLS[TLS Termination<br/>HTTPS Only]
            WAF[Web Application Firewall<br/>DDoS Protection]
        end
        
        subgraph "Network Policies"
            NP1[Ingress Rules<br/>Only from ingress-nginx<br/>Only from monitoring]
            NP2[Egress Rules<br/>DNS, API Server<br/>Controlled outbound]
        end
    end
    
    subgraph "Application Security"
        subgraph "Input Validation"
            IV1[Rate Limiting<br/>100 req/min per IP]
            IV2[Content-Type Check<br/>application/json only]
            IV3[Pydantic Validation<br/>Schema enforcement]
            IV4[UserId Pattern<br/>^[a-zA-Z0-9._@-]+$]
        end
        
        subgraph "Security Headers"
            SH1[HSTS<br/>max-age=31536000]
            SH2[CSP<br/>Content Security Policy]
            SH3[X-Frame-Options: DENY]
            SH4[X-Content-Type-Options: nosniff]
        end
    end
    
    subgraph "Container Security"
        subgraph "Pod Security"
            PS1[runAsNonRoot: true<br/>runAsUser: 1000]
            PS2[readOnlyRootFilesystem: true]
            PS3[allowPrivilegeEscalation: false]
            PS4[capabilities: drop ALL]
        end
        
        subgraph "Resource Limits"
            RL1[CPU Limits<br/>250m-500m]
            RL2[Memory Limits<br/>256Mi-512Mi]
            RL3[Ephemeral Storage<br/>Controlled temp files]
        end
    end
    
    subgraph "Data Security"
        subgraph "Data Validation"
            DV1[Size Limits<br/>1MB max payload]
            DV2[JSON Sanitization<br/>Prevent injection]
            DV3[Memory Protection<br/>Resource monitoring]
        end
        
        subgraph "Access Control"
            AC1[No Authentication<br/>Public API by design]
            AC2[Rate-based Protection<br/>Abuse prevention]
            AC3[Request Tracing<br/>Audit logging]
        end
    end
    
    TLS --> IV1
    WAF --> IV1
    
    IV1 --> IV2
    IV2 --> IV3
    IV3 --> IV4
    
    IV4 --> SH1
    SH1 --> SH2
    SH2 --> SH3
    SH3 --> SH4
    
    PS1 --> PS2
    PS2 --> PS3
    PS3 --> PS4
    
    RL1 --> RL2
    RL2 --> RL3
    
    DV1 --> DV2
    DV2 --> DV3
    
    AC1 --> AC2
    AC2 --> AC3
    
    NP1 --> NP2
```

---

## 🔄 Request Processing Flow

```mermaid
flowchart TD
    START([Client Request]) --> RATE{Rate Limit<br/>Check}
    RATE -->|Pass| CONTENT{Content-Type<br/>Valid?}
    RATE -->|Fail| RATE_ERROR[429 Too Many Requests]
    
    CONTENT -->|Valid| VALIDATE{Input<br/>Validation}
    CONTENT -->|Invalid| CONTENT_ERROR[415 Unsupported Media Type]
    
    VALIDATE -->|Valid| HASH[Calculate MD5 Hash<br/>hash = md5(userId)]
    VALIDATE -->|Invalid| VALIDATE_ERROR[400 Bad Request]
    
    HASH --> SHARD[Calculate Shard ID<br/>shard_id = hash % num_shards]
    
    SHARD --> LOCK[Acquire Shard Lock<br/>Thread Safety]
    
    LOCK --> STORE{Store<br/>Operation}
    STORE -->|New User| CREATE[Create New Entry<br/>is_update = false]
    STORE -->|Existing User| UPDATE[Update Existing<br/>is_update = true]
    
    CREATE --> METRICS[Update Metrics<br/>Counters & Gauges]
    UPDATE --> METRICS
    
    METRICS --> UNLOCK[Release Shard Lock]
    
    UNLOCK --> SUCCESS["200 Success Response<br/>success: true, shard_id: N"]
    
    RATE_ERROR --> END([Response])
    CONTENT_ERROR --> END
    VALIDATE_ERROR --> END
    SUCCESS --> END
    
    style START fill:#e1f5fe
    style END fill:#e8f5e8
    style RATE_ERROR fill:#ffebee
    style CONTENT_ERROR fill:#ffebee
    style VALIDATE_ERROR fill:#ffebee
    style SUCCESS fill:#e8f5e8
```

---

## 📈 Scaling Architecture

```mermaid
graph TB
    subgraph "Horizontal Scaling"
        subgraph "Pod Scaling (HPA)"
            HPA[HorizontalPodAutoscaler<br/>Min: 2, Max: 10]
            CPU[CPU Threshold: 70%]
            MEM[Memory Threshold: 80%]
            CUSTOM[Custom Metrics<br/>Requests/sec]
        end
        
        subgraph "Load Distribution"
            LB[Load Balancer<br/>Round Robin]
            POD1[Pod 1<br/>~100 RPS]
            POD2[Pod 2<br/>~100 RPS]
            PODN[Pod N<br/>~100 RPS]
        end
    end
    
    subgraph "Vertical Scaling"
        subgraph "Resource Scaling"
            RES1[CPU: 250m → 500m → 1000m]
            RES2[Memory: 256Mi → 512Mi → 1Gi]
            RES3[Storage: EmptyDir → PVC]
        end
        
        subgraph "Shard Scaling"
            SHARD1[4 Shards → 8 Shards]
            SHARD2[Better Distribution]
            SHARD3[Lower Memory/Shard]
        end
    end
    
    subgraph "Future Scaling"
        subgraph "Data Layer"
            REDIS[Redis Backend<br/>Persistent Storage]
            CLUSTER[Redis Cluster<br/>Distributed Cache]
            DB[PostgreSQL<br/>Long-term Storage]
        end
        
        subgraph "Architecture"
            MICRO[Microservices<br/>Service Decomposition]
            EVENT[Event-Driven<br/>Message Queues]
            MULTI[Multi-Region<br/>Global Distribution]
        end
    end
    
    HPA --> CPU
    HPA --> MEM
    HPA --> CUSTOM
    
    CPU --> LB
    MEM --> LB
    CUSTOM --> LB
    
    LB --> POD1
    LB --> POD2
    LB --> PODN
    
    RES1 --> RES2
    RES2 --> RES3
    
    SHARD1 --> SHARD2
    SHARD2 --> SHARD3
    
    REDIS --> CLUSTER
    CLUSTER --> DB
    
    MICRO --> EVENT
    EVENT --> MULTI
```

---

## 🧪 Testing Architecture

```mermaid
graph TB
    subgraph "Testing Pyramid"
        subgraph "E2E Tests (5%)"
            E2E1[Full API Workflows]
            E2E2[K8s Deployment Tests]
            E2E3[Integration Scenarios]
        end
        
        subgraph "Integration Tests (25%)"
            INT1[FastAPI + Engine]
            INT2[Database Operations]
            INT3[Metrics Collection]
            INT4[Health Checks]
        end
        
        subgraph "Unit Tests (70%)"
            UNIT1[Sharding Algorithm]
            UNIT2[Data Models]
            UNIT3[Business Logic]
            UNIT4[Error Handling]
        end
    end
    
    subgraph "Performance Testing"
        subgraph "Load Testing"
            LOAD1[Concurrent Users<br/>100 users, 10 threads]
            LOAD2[Throughput Testing<br/>Target: 45+ RPS]
            LOAD3[Shard Distribution<br/>Balance Quality]
        end
        
        subgraph "Stress Testing"
            STRESS1[Memory Pressure<br/>1000+ users]
            STRESS2[CPU Intensive<br/>High request rate]
            STRESS3[Resource Limits<br/>Container constraints]
        end
    end
    
    subgraph "Quality Gates"
        subgraph "Coverage"
            COV1[Unit Tests: ≥90%]
            COV2[Integration: ≥80%]
            COV3[E2E: ≥70%]
        end
        
        subgraph "Performance"
            PERF1[Success Rate: ≥95%]
            PERF2[P95 Latency: <100ms]
            PERF3[Memory Growth: <2x]
            PERF4[Shard Balance: CV<0.1]
        end
    end
    
    subgraph "CI/CD Pipeline"
        subgraph "Automated Testing"
            CI1[GitHub Actions<br/>Test Runner]
            CI2[Docker Build<br/>Image Testing]
            CI3[K8s Deployment<br/>Smoke Tests]
        end
        
        subgraph "Quality Checks"
            QC1[Code Coverage<br/>Codecov Integration]
            QC2[Security Scan<br/>Container Analysis]
            QC3[Performance Baseline<br/>Regression Detection]
        end
    end
    
    UNIT1 --> INT1
    UNIT2 --> INT2
    UNIT3 --> INT3
    UNIT4 --> INT4
    
    INT1 --> E2E1
    INT2 --> E2E2
    INT3 --> E2E3
    
    LOAD1 --> STRESS1
    LOAD2 --> STRESS2
    LOAD3 --> STRESS3
    
    COV1 --> PERF1
    COV2 --> PERF2
    COV3 --> PERF3
    
    CI1 --> QC1
    CI2 --> QC2
    CI3 --> QC3
```

---

*These Mermaid diagrams provide a comprehensive visual representation of the Sharded Data Service architecture, covering all major components, flows, and relationships in the system.*