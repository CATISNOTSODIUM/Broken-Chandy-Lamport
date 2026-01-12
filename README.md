### An attempt of implementing Chandy Lamport's Snapshot Algorithm

![alt text](figure/chandy-lamport.png)

### Quick start
```bash
go run --race ./cmd                                                         
```

### Sanity check
```bash
awk '{for(i=1;i<=NF;i++) if($i=="SGD") sum+=$(i-1)} END {print sum}' [file_name.log]
# should get 50000 for one snapshot
```