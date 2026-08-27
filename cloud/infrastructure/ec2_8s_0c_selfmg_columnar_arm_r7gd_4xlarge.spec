[infrastructure]
provider = aws
type = ec2
os_arch = arm
service = columnar

[clusters]
goldfish =
        ec2.ec2_cluster_1.ec2_node_group_1.1:kv,cbas
        ec2.ec2_cluster_1.ec2_node_group_1.2:kv,cbas
        ec2.ec2_cluster_1.ec2_node_group_1.3:kv,cbas
        ec2.ec2_cluster_1.ec2_node_group_1.4:kv,cbas
        ec2.ec2_cluster_1.ec2_node_group_1.5:kv,cbas
        ec2.ec2_cluster_1.ec2_node_group_1.6:kv,cbas
        ec2.ec2_cluster_1.ec2_node_group_1.7:kv,cbas
        ec2.ec2_cluster_1.ec2_node_group_1.8:kv,cbas

[ec2]
clusters = ec2_cluster_1

[ec2_cluster_1]
node_groups = ec2_node_group_1
storage_class = gp3

[ec2_node_group_1]
instance_type = r7gd.4xlarge
instance_capacity = 8

[storage]
data = /data/data
analytics = /data/analytics

[parameters]
OS = Ubuntu 20.04
CPU = r7gd.4xlarge (16 vCPU)
Memory = 128GB
Disk = Local NVMe SSD 950GB
