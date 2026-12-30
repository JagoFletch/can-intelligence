# CAN Intelligence head unit

Initial Android 10 parking display prototype. Enter Pi hostname or IP; defaults to port 8090. Uses GET /api/parking and GET /api/parking/calibration. Local HTTP only, on a trusted Wi-Fi network. No CAN transmission or vehicle control. Artwork and estimation logic copied from main.go at 447a1a3914a31d027371b59ab403bf6c877a1644; future work should share the artwork at source. Front sensors unavailable, reverse signature provisional. Display only; retain factory assistance. GitHub Actions builds a debug APK. Not yet tested on ATOTO.

Remaining: live decoded signal API, dynamic dashboard/editor, mDNS, validated reverse activation, background service, overlay/camera integration, simulation and automated UI tests.