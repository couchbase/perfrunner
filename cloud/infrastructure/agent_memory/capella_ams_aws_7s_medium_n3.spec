[infrastructure]
provider = capella
backend = aws
agent_memory = true

[clusters]
couchbase1 =
        ec2.ec2_cluster_1.ec2_node_group_1.1:kv,index,n1ql
        ec2.ec2_cluster_1.ec2_node_group_1.2:kv,index,n1ql
        ec2.ec2_cluster_1.ec2_node_group_1.3:kv,index,n1ql
        ec2.ec2_cluster_1.ec2_node_group_3.1:fts
        ec2.ec2_cluster_1.ec2_node_group_3.2:fts
        ec2.ec2_cluster_1.ec2_node_group_3.3:fts
        ec2.ec2_cluster_1.ec2_node_group_3.4:fts

[clients]
workers1 =
        ec2.ec2_cluster_1.ec2_node_group_2.1

[utilities]
profile = default

[ec2]
clusters = ec2_cluster_1

[ec2_cluster_1]
node_groups = ec2_node_group_1,ec2_node_group_2,ec2_node_group_3
storage_class = gp3

[ec2_node_group_1]
instance_type = m5.4xlarge
instance_capacity = 3
volume_size = 100
iops = 3000

[ec2_node_group_2]
instance_type = c5.4xlarge
instance_capacity = 1
volume_size = 100

[ec2_node_group_3]
instance_type = c5.4xlarge
instance_capacity = 4
volume_size = 100
iops = 3000

[agent_memory]
instance_type = medium
instance_capacity = 3

[storage]
data = /data

[metadata]
source = default_capella

[parameters]
CPU = Data/Index/N1QL: m5.4xlarge (16 vCPU), FTS: c5.4xlarge (16 vCPU)
Memory = 64GB Data/Index/N1QL, 32GB FTS
Disk = EBS gp3, 100GB, 3000 IOPS
