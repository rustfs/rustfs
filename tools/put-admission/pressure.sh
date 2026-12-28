#!/bin/bash
# Linux snapshot for the two storage nodes. Only match threads present at both endpoints.
set -euo pipefail
umask 077
pid=$(pgrep -x -u "$(id -u)" rustfs)
[[ $pid =~ ^[0-9]+$ ]]
read -r _ _ _ _ _ _ _ _ _ _ _ _ _ user sys _ _ _ _ _ _ start _ <"/proc/$pid/stat"
dir=/opt/p0
prev=$dir/pressure.before
now=$dir/pressure.now
for file in /proc/"$pid"/task/*/schedstat;do
  tid=${file%/*}
  if read -r run wait slices <"$file" 2>/dev/null;then
    echo "${tid##*/}" "$run" "$wait" "$slices"
  fi
done >"$now"
test -s "$now"
echo "process $pid $start $user $sys $(getconf CLK_TCK)"
df -Pi /data1 /data2 | awk 'NR>1{print "inode" NR-1,$2,$4}'
if [[ -f $prev ]];then
 awk 'NR==FNR{w[$1]=$3;r[$1]=$2;s[$1]=$4;next}
 $1 in w && $2>=r[$1] && $3>=w[$1] && $4>=s[$1] {n++;cpu+=$2-r[$1];wait+=$3-w[$1];switches+=$4-s[$1]}
 END{printf "scheduler %d %.0f %.0f %.0f\n",n,cpu,wait,switches}' "$prev" "$now"
fi
mv "$now" "$prev"
