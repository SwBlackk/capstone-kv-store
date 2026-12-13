#!/bin/bash
pkill -f '[k]v_node.py' || true
rm -rf ~/kv_data ~/coordinator.log

scp -i ~/capstone-key.pem -o StrictHostKeyChecking=no ~/kv_node.py ec2-user@10.0.11.243:~/
scp -i ~/capstone-key.pem -o StrictHostKeyChecking=no ~/kv_node.py ec2-user@10.0.12.14:~/

ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.11.243 "pkill -f '[k]v_node.py' || true; sleep 1; rm -rf ~/kv_data ~/shard*.log"
ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.12.14 "pkill -f '[k]v_node.py' || true; sleep 1; rm -rf ~/kv_data ~/shard*.log"

nohup python3 ~/kv_node.py --role coordinator --node-id coordinator-1 --port 8000 --default-w 2 --default-r 1 > ~/coordinator.log 2>&1 </dev/null &
sleep 2

ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.11.243 \
  "nohup python3 ~/kv_node.py --role shard --shard-id shard-1 --replica-id shard-1-leader --replica-role leader --port 8001 --coordinator-url http://10.0.1.146:8000 --advertise-url http://10.0.11.243:8001 > ~/shard1_leader.log 2>&1 </dev/null &"
sleep 1

ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.11.243 \
  "nohup python3 ~/kv_node.py --role shard --shard-id shard-1 --replica-id shard-1-follower-1 --replica-role follower --port 8002 --coordinator-url http://10.0.1.146:8000 --leader-url http://10.0.11.243:8001 --advertise-url http://10.0.11.243:8002 > ~/shard1_f1.log 2>&1 </dev/null &"

ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.12.14 \
  "nohup python3 ~/kv_node.py --role shard --shard-id shard-1 --replica-id shard-1-follower-2 --replica-role follower --port 8003 --coordinator-url http://10.0.1.146:8000 --leader-url http://10.0.11.243:8001 --advertise-url http://10.0.12.14:8003 > ~/shard1_f2.log 2>&1 </dev/null &"

ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.12.14 \
  "nohup python3 ~/kv_node.py --role shard --shard-id shard-2 --replica-id shard-2-leader --replica-role leader --port 8001 --coordinator-url http://10.0.1.146:8000 --advertise-url http://10.0.12.14:8001 > ~/shard2_leader.log 2>&1 </dev/null &"
sleep 1

ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.12.14 \
  "nohup python3 ~/kv_node.py --role shard --shard-id shard-2 --replica-id shard-2-follower-1 --replica-role follower --port 8002 --coordinator-url http://10.0.1.146:8000 --leader-url http://10.0.12.14:8001 --advertise-url http://10.0.12.14:8002 > ~/shard2_f1.log 2>&1 </dev/null &"

ssh -n -i ~/capstone-key.pem -o StrictHostKeyChecking=no ec2-user@10.0.11.243 \
  "nohup python3 ~/kv_node.py --role shard --shard-id shard-2 --replica-id shard-2-follower-2 --replica-role follower --port 8003 --coordinator-url http://10.0.1.146:8000 --leader-url http://10.0.12.14:8001 --advertise-url http://10.0.11.243:8003 > ~/shard2_f2.log 2>&1 </dev/null &"

sleep 4
cat ~/coordinator.log
curl -s http://localhost:8000/shards | python3 -m json.tool