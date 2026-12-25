================================================================================
CSE361: Computer Networking — Major Task (Fall 2026)
Project 1: P2P-CASP (Decentralized Cartographer)
================================================================================

TEAM MEMBERS:
  - Tarek Ahmed Abdelrahmen Hassouna (24P0313)
  - Ziad Elnoby Shehto Taea Ismail   (24P0244)
  - Marwan Ayman Sayed Draz          (24P0246)
  - Karem Adel Taha Ahmed            (24P0325)

INSTRUCTORS:
  - Prof. Ayman Bahaa-Eldin
  - Dr. Karim Emara
  - TA. Mostafa Ashraf

GITHUB REPOSITORY:
  https://github.com/TarekHassouna/P2P-CASP-Phase1

DEMO VIDEO LINK (<= 10 minutes — set access to "Anyone with the link can view"):
  [PASTE YOUR UPLOADED GOOGLE DRIVE / YOUTUBE DEMO VIDEO LINK HERE BEFORE LMS UPLOAD]

DELIVERABLES INCLUDED:
  1. Final Mini-RFC (8 pages)          : P2P-CASP_Phase2_MiniRFC.pdf
  2. Technical Report (7 pages)        : P2P-CASP_Phase3_Technical_Report.pdf
  3. Presentation Slides (10 slides)   : P2P-CASP_Presentation.pptx
  4. Protocol Implementation (UDP)     : packet_utils.py, custom_udp_server.py, custom_udp_client.py
  5. Reproducible Experiment Scripts   : run_swarm.py, run_experiments.sh, plot_results.py
  6. Unit & Loopback Test Suite        : tests/test_packet_utils.py
  7. Raw & Aggregated CSV Measurements : logs/raw_runs.csv, logs/summary_stats.csv
  8. Real Wireshark Captures (8 pcaps) : pcaps/*.pcap (2 runs per test scenario)
  9. Plotted Graphs (4 figures)        : plots/*.png

HOW TO RUN LOCALLY:
  1. Unit & loopback tests:
       python -m unittest discover -s tests -v
  2. Full 5-run reproducible evaluation across all 4 scenarios:
       python run_swarm.py --scenario all --repeats 5
       python plot_results.py
  3. Capture .pcap files manually in Wireshark:
       Start Wireshark on Loopback -> run `python run_swarm.py --scenario baseline`
       -> filter `udp.port >= 50000` -> File > Save As (.pcap)
  4. Linux / WSL2 tc netem + tcpdump automated runner:
       chmod +x run_experiments.sh
       sudo ./run_experiments.sh all 5
================================================================================
