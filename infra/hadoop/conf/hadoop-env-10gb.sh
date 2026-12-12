
# mWallet - heaps des demons Hadoop (profil 10 Go), ajoute a hadoop-env.sh.
# Les anciens noms HADOOP_*_OPTS sont definis plus haut et ont priorite sur
# HDFS_*_OPTS dans Hadoop 3 : on fixe donc les deux.
NN_HEAP="-Xms256m -Xmx384m"; SNN_HEAP="-Xms128m -Xmx192m"; DN_HEAP="-Xms128m -Xmx256m"
export HDFS_NAMENODE_OPTS="$NN_HEAP $HDFS_NAMENODE_OPTS";   export HADOOP_NAMENODE_OPTS="$NN_HEAP $HADOOP_NAMENODE_OPTS"
export HDFS_SECONDARYNAMENODE_OPTS="$SNN_HEAP";              export HADOOP_SECONDARYNAMENODE_OPTS="$SNN_HEAP $HADOOP_SECONDARYNAMENODE_OPTS"
export HDFS_DATANODE_OPTS="$DN_HEAP";                        export HADOOP_DATANODE_OPTS="$DN_HEAP $HADOOP_DATANODE_OPTS"
export YARN_RESOURCEMANAGER_OPTS="-Xms256m -Xmx384m"
export YARN_NODEMANAGER_OPTS="-Xms128m -Xmx256m"
export HADOOP_CLIENT_OPTS="-Xmx256m"
