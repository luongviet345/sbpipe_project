cat << 'EOF' > run_test.sh
#!/bin/bash
set -e

echo "=== 1. Nap module ==="
sudo rmmod sbpipe 2>/dev/null || true
sudo dmesg -C
sudo insmod sbpipe.ko capacity=4096
sudo chmod 666 /dev/sbpipe0 /dev/sbpipe1

echo "=== 2. Chay test (60s stress) ==="
./test_sbpipe 60

echo "=== 3. Kiem tra rmmod khi dang mo file ==="
exec 3</dev/sbpipe0
if sudo rmmod sbpipe 2>/dev/null; then
    echo "[FAIL] rmmod thanh cong khi file dang mo!"
    exit 1
fi
exec 3<&-
sudo rmmod sbpipe
echo "[PASS] TC08: rmmod bi tu choi khi dang mo va go sach sau khi dong"

echo "=== 4. Kiem tra dmesg ==="
if sudo dmesg | grep -E "BUG|WARNING|Oops|Call Trace"; then
    echo "[FAIL] Phat hien loi trong dmesg!"
    exit 1
fi
echo "[PASS] dmesg sach se!"
EOF
chmod +x run_test.sh