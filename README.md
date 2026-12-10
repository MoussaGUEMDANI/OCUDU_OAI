# Monolithic versus Disaggregated 5G-RAN Open Systems

Configurations and scripts for the paper "Monolithic versus Disaggregated
5G-RAN Open Systems" (IEEE TNSM).

## Testbed
- Server 1: 5G core (Open5GS)
- Server 2: O-CU (disaggregated deployment)
- Server 3: gNB (monolithic) or O-DU (disaggregated)
- O-RU: Benetel RAN650, split Option 7.2x, PTP LLS-C1
- 100 MHz, TDD DDDDDDDSUU, 4 DL layers, 1 UL layer

## Software
- OAI (Duranta) tag 2026.w43
- OCUDU commit 2563975

## Content
- `system/`: CPU, OS, RT kernel, and NIC of each server
- `configs/oai/`, `configs/ocudu/`: monolithic gNB, O-CU, and O-DU configurations
- `configs/oru/`: Benetel RAN650 parameters
- `configs/open5gs/`: AMF, SMF, and UPF configurations
- `configs/ptp/`: ptp4l and phc2sys configuration (Server 3 is the T-GM)
- `scripts/metric/metric_collectors/`: RAN, CPU, and fronthaul metric collectors

## Citation
M. Guemdani, H. De Oliveira, P. Gu, M. Kaneko, R.-G. Cheng, C. D. Phung, and S. Secci,
"Monolithic versus Disaggregated 5G-RAN Open Systems,"
HAL preprint hal-05753391, 2026. [Online]. Available: https://hal.science/hal-05753391

```bibtex
@unpublished{guemdani2026monolithic,
  author = {Guemdani, Moussa and De Oliveira, Hugo and Gu, Pengwenlong and Kaneko, Megumi and Cheng, Ray-Guang and Phung, Chi Dung and Secci, Stefano},
  title  = {Monolithic versus Disaggregated 5G-RAN Open Systems},
  note   = {HAL preprint hal-05753391},
  year   = {2026},
  url    = {https://hal.science/hal-05753391}
}
```
