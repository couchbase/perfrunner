[clusters]
hebe =
    172.23.100.190:kv
    172.23.100.191:kv,index,n1ql

[mcp_servers]
mcp_servers =
    172.23.100.192
    172.23.100.193
    172.23.100.204
    172.23.100.205
    172.23.100.206
    172.23.100.207
    172.23.97.252
    172.23.97.253
    172.23.98.8
    172.23.100.194

[clients]
hosts =
    172.23.97.250
    172.23.97.251

[storage]
data = /data
index = /data

[metadata]
cluster = hebe
