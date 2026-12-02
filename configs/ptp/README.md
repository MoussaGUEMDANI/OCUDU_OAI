# PTP (LLS-C1)

Server 3 (gNB / O-DU) is the PTP grandmaster (T-GM) for the Benetel RAN650 O-RU (T-TSC),
over the Intel E810-C fronthaul port (enp193s0f1np1).

- ptp4l:   /usr/local/sbin/ptp4l -i enp193s0f1np1 -m -f /etc/ptp4l.conf --tx_timestamp_timeout=100
- phc2sys: /usr/local/sbin/phc2sys -s CLOCK_REALTIME -c /dev/ptp0 -O 0 -m
           (disciplines the E810 PHC from the system clock)

Both run as systemd services (files in this folder).
