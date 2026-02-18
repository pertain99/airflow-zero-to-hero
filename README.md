# Airflow: 从零到精通 | Zero to Hero

📖 **配套代码仓库** — 本书所有 DAG、配置文件、数据集与练习的完整代码。

**作者:** 马宁 (Ning Ma) | 首席数据工程师

---

## 📁 目录结构

```
├── ch00-setup/          # 第0章：环境搭建 (Docker Compose)
├── ch02-first-dag/      # 第2章：你的第一个 DAG
├── ch03-architecture/   # 第3章：架构探索
├── ch04-taskflow/       # 第4章：TaskFlow API
├── ch05-operators/      # 第5章：Operator 大军
├── ch06-scheduling/     # 第6章：调度
├── ch07-branching/      # 第7章：分支与动态 DAG
├── ch08-connections/    # 第8章：连接与密钥
├── ch09-testing/        # 第9章：测试
├── ch10-debugging/      # 第10章：调试与监控
├── ch11-performance/    # 第11章：性能优化
├── ch12-deployment/     # 第12章：部署
├── ch13-custom-ops/     # 第13章：自定义 Operator
├── ch14-modern-stack/   # 第14章：现代数据栈
├── ch16-capstone/       # 第16章：毕业项目 (StockPulse)
├── docker-compose.yaml  # 通用 Airflow 环境
└── data/                # 示例数据集
```

## 🚀 快速开始

```bash
# 克隆仓库
git clone https://github.com/pertain99/airflow-zero-to-hero.git
cd airflow-zero-to-hero

# 启动 Airflow 环境
docker compose up -d

# 访问 Airflow UI
open http://localhost:8080
# 用户名: admin / 密码: admin
```

## 📋 环境要求

- Docker Desktop (4 GB+ 内存)
- Python 3.9+
- Git

## 📖 关于本书

**Airflow: 从零到精通** 是一本实战导向的 Apache Airflow 教程，覆盖 Airflow 3.x。

- 16 章 + 5 个附录
- 从零基础到生产级部署
- 真实数据集 + 可运行代码
- 中文版 & English Edition

## 📜 License

MIT License — 代码可自由使用。书籍内容版权归作者所有。
