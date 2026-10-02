[infrastructure]
provider = capella
backend = aws

[clusters]
couchbase1 =
        ec2.ec2_cluster_1.ec2_node_group_1.1:kv
        ec2.ec2_cluster_1.ec2_node_group_1.2:kv
        ec2.ec2_cluster_1.ec2_node_group_1.3:kv
        ec2.ec2_cluster_1.ec2_node_group_1.4:kv
        ec2.ec2_cluster_1.ec2_node_group_1.5:kv
        ec2.ec2_cluster_1.ec2_node_group_1.6:kv
        ec2.ec2_cluster_1.ec2_node_group_1.7:kv
        ec2.ec2_cluster_1.ec2_node_group_1.8:kv
        ec2.ec2_cluster_1.ec2_node_group_1.9:kv
        ec2.ec2_cluster_1.ec2_node_group_1.10:kv
        ec2.ec2_cluster_1.ec2_node_group_1.11:kv
        ec2.ec2_cluster_1.ec2_node_group_1.12:kv

[clients]
workers1 =
        ec2.ec2_cluster_1.ec2_node_group_2.1

[utilities]
profile = default

[ec2]
clusters = ec2_cluster_1

[ec2_cluster_1]
node_groups = ec2_node_group_1,ec2_node_group_2
storage_class = gp3

[ec2_node_group_1]
instance_type = r5.4xlarge
instance_capacity = 12
volume_size = 16000
iops = 16000

[ec2_node_group_2]
instance_type = c5.24xlarge
instance_capacity = 1
volume_size = 100

[storage]
data = var/cb/data

[metadata]
source = default_capella

[parameters]
OS = Amazon Linux 2
CPU = r5.4xlarge (16 vCPU)
Memory = 128 GB
Disk = EBS gp3, 16000GB, 16000 IOPS


