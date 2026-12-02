# Metric collectors (Server 3: gNB / O-DU)

| Script | Deployment |
|---|---|
| oai_mono_collector.py   | OAI monolithic gNB |
| oai_du_collector.py     | OAI O-DU (disaggregated) |
| ocudu_mono_collector.py | OCUDU monolithic gNB |
| ocudu_du_collector.py   | OCUDU O-DU (disaggregated) |

Each script runs during a test and records, every 1 s:
- RAN metrics of the stack (MAC, RLC, PRB, MCS, CQI, BLER, SNR, drops);
- CPU usage of the gNB / O-DU process (psutil, per-process time from /proc/<pid>/stat);
- fronthaul rate (ifstat).

Results are written under ./results/.
