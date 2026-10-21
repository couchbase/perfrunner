[infrastructure]
provider = aws
type = ec2

[clusters]
couchbase1 =
        ec2.ec2_cluster_1.ec2_node_group_1.1:kv
        ec2.ec2_cluster_1.ec2_node_group_1.2:kv
        ec2.ec2_cluster_1.ec2_node_group_1.3:kv

[clients]
workers1 =
        ec2.ec2_cluster_1.ec2_node_group_2.1
        ec2.ec2_cluster_1.ec2_node_group_2.2
        ec2.ec2_cluster_1.ec2_node_group_2.3
        ec2.ec2_cluster_1.ec2_node_group_2.4
        ec2.ec2_cluster_1.ec2_node_group_2.5

[utilities]
profile = default

[ec2]
clusters = ec2_cluster_1

[ec2_cluster_1]
node_groups = ec2_node_group_1,ec2_node_group_2
storage_class = gp3

# No EBS volume: data goes on the instance-store NVMe, mounted at /data
[ec2_node_group_1]
instance_type = m6id.4xlarge
instance_capacity = 3
volume_size = 0

[ec2_node_group_2]
instance_type = c5.24xlarge
instance_capacity = 5
volume_size = 100

[storage]
data = /data

[parameters]
OS = Amazon Linux 2
CPU = m6id.4xlarge (16 vCPU)
Memory = 64 GB
Disk = NVMe SSD 950 GB (instance store)
