[infrastructure]
provider = capella
backend = aws

[clusters]
couchbase1 =
        ec2.ec2_cluster_1.ec2_node_group_1.1:kv,index,n1ql,fts
        ec2.ec2_cluster_1.ec2_node_group_1.2:kv,index,n1ql,fts
        ec2.ec2_cluster_1.ec2_node_group_1.3:kv,index,n1ql,fts
couchbase2 =
        ec2.ec2_cluster_2.ec2_node_group_1.1:kv,index,n1ql,fts
        ec2.ec2_cluster_2.ec2_node_group_1.2:kv,index,n1ql,fts
        ec2.ec2_cluster_2.ec2_node_group_1.3:kv,index,n1ql,fts
couchbase3 =
        ec2.ec2_cluster_3.ec2_node_group_1.1:kv,index,n1ql,fts
        ec2.ec2_cluster_3.ec2_node_group_1.2:kv,index,n1ql,fts
        ec2.ec2_cluster_3.ec2_node_group_1.3:kv,index,n1ql,fts
couchbase4 =
        ec2.ec2_cluster_4.ec2_node_group_1.1:kv,index,n1ql,fts
        ec2.ec2_cluster_4.ec2_node_group_1.2:kv,index,n1ql,fts
        ec2.ec2_cluster_4.ec2_node_group_1.3:kv,index,n1ql,fts
couchbase5 =
        ec2.ec2_cluster_5.ec2_node_group_1.1:kv,index,n1ql,fts
        ec2.ec2_cluster_5.ec2_node_group_1.2:kv,index,n1ql,fts
        ec2.ec2_cluster_5.ec2_node_group_1.3:kv,index,n1ql,fts

[clients]
workers1 =
        ec2.ec2_cluster_1.ec2_node_group_2.1

[utilities]
profile = default

[ec2]
clusters = ec2_cluster_1,ec2_cluster_2,ec2_cluster_3,ec2_cluster_4,ec2_cluster_5

[ec2_cluster_1]
node_groups = ec2_node_group_1,ec2_node_group_2
storage_class = gp3

[ec2_cluster_2]
node_groups = ec2_node_group_1
storage_class = gp3

[ec2_cluster_3]
node_groups = ec2_node_group_1
storage_class = gp3

[ec2_cluster_4]
node_groups = ec2_node_group_1
storage_class = gp3

[ec2_cluster_5]
node_groups = ec2_node_group_1
storage_class = gp3

[ec2_node_group_1]
instance_type = m5.2xlarge
instance_capacity = 3
volume_size = 100
iops = 3000

[ec2_node_group_2]
instance_type = c5.4xlarge
instance_capacity = 1
volume_size = 100

[storage]
data = /data

[metadata]
source = default_capella

[parameters]
CPU = m5.2xlarge (8 vCPU)
Memory = 32 GB
Disk = EBS gp3, 100GB, 3000 IOPS
