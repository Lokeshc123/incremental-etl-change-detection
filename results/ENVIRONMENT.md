# Environment of the reported runs

**Recorded manually by the author, not captured automatically.** Each run's `config.json` captures only what the runner could read itself: PostgreSQL version and settings, Python, psycopg and libpq versions, and the kernel string (`Linux-6.17.0-1022-azure` for the runs below).

| Item | Value |
| --- | --- |
| Cloud VM | Azure `Standard_D4s_v5` |
| CPU | 4 vCPUs, Intel Xeon Platinum 8370C |
| Memory | 16 GB |
| OS | Ubuntu 24.04 |
| Docker | 29.1.3 |
| Disk | 64 GiB Premium SSD |
| Disk tier, `matrix` run (`20261002T170614Z_matrix`) | P6 |
| Disk tier, `late_commit` and `cost` runs (`20261002T195551Z_late_commit`, `20261002T203510Z_cost`) | P30 |
| Disk tier, stopped run (`results/incomplete/20261002T174717Z_cost`) | P6 |

PostgreSQL and Python ran in the containers pinned in `docker-compose.yml` and `Dockerfile`.
