
#!/bin/bash

set -euo pipefail

echo "======================================"
echo "       SBPIPE AUTOMATED TEST"
echo "======================================"

# Kiem tra file can thiet
if [ ! -f sbpipe.ko ]; then
    echo "[FAIL] Khong tim thay sbpipe.ko"
    exit 1
fi

if [ ! -x ./test_sbpipe ]; then
    echo "[FAIL] Khong tim thay test_sbpipe hoac chua co quyen chay"
    exit 1
fi

echo "[1] Nap module"

sudo rmmod sbpipe 2>/dev/null || true
sudo dmesg -C

sudo insmod sbpipe.ko capacity=4096
sudo chmod 666 /dev/sbpipe0 /dev/sbpipe1

echo "[2] Chay cac testcase (stress 60 giay)"

./test_sbpipe 60

echo "[3] Kiem tra rmmod khi dang mo file"

exec 3</dev/sbpipe0

if sudo rmmod sbpipe 2>/dev/null; then
    echo "[FAIL] rmmod thanh cong khi file dang mo"
    exec 3<&-
    exit 1
else
    echo "[PASS] rmmod bi tu choi khi file dang mo"
fi

exec 3<&-

sudo rmmod sbpipe

echo "[PASS] Da go module thanh cong sau khi dong file"

echo "[4] Kiem tra dmesg"

if sudo dmesg | grep -Ei 'BUG:|WARNING:|Oops:|Call Trace:|kernel panic'; then
    echo "[FAIL] Phat hien loi kernel"
    exit 1
fi

echo "[PASS] dmesg khong co loi kernel"

echo "======================================"
echo "       ALL TESTS COMPLETED"
echo "======================================"
