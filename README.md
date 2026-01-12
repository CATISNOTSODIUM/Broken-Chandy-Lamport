### An attempt of implementing Chandy Lamport's Snapshot Algorithm

![alt text](figure/chandy-lamport.png)

### Sanity check
```
awk '{for(i=1;i<=NF;i++) if($i=="SGD") sum+=$(i-1)} END {print sum}' [file_name.log]
# should get 50000 for one snapshot
```