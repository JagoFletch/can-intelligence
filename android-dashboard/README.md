# CAN Intelligence head unit

Initial Android 10 parking display prototype. Enter Pi hostname or IP; defaults to port 8090. Uses GET /api/parking and GET /api/parking/calibration. Local HTTP only, on a trusted Wi-Fi network. No CAN transmission or vehicle control. Artwork and estimation logic copied from main.go at 447a1a3914a31d027371b59ab403bf6c877a1644; future work should share the artwork at source. Front sensors unavailable, reverse signature provisional. Display only; retain factory assistance. GitHub Actions builds a debug APK. Not yet tested on ATOTO.

Remaining: live decoded signal API, dynamic dashboard/editor, mDNS, validated reverse activation, background service, overlay/camera integration, simulation and automated UI tests.

## Startup and deployment
Enable Start background telemetry at boot after connecting successfully. This is opt-in, requires a previously saved Pi address, and starts the foreground service rather than opening an activity. Android 15 and later skip this boot path. Overlay permission is separate. ATOTO sleep/resume behaviour requires device testing. For DNS-SD install can-intelligence.service.xml as /etc/avahi/services/can-intelligence.service and enable avahi-daemon. Mileage summary reads the logger database without modifying it; verify service account read permissions. No changes to Wi-Fi mode selection are included.


## v0.3.0: expandable telemetry bar
The overlay consumes the Pi's existing GET /api/signals/live catalogue and parking endpoints. A Pi running the current live-signal implementation (for example feature/automatic-mileage-sync at 546249a or later) requires no Android-specific backend patch. The initial display is a full-width floating bar at 10% of display height; tap a tile to expand and tap the instrument again to collapse. The gear button exposes widget selection/order, width, collapsed/expanded height and optional automatic parking. The application never changes CAN settings or sends vehicle commands. Only the overlay is currently supported: reserving screen area for unrelated apps requires Android system/OEM window-management privileges and must be validated on the ATOTO before enabling. No global display geometry is modified. Mileage screen continues to require the legacy /api/mileage backend, which is not on the latest Pi branch.
