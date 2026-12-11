#!/bin/bash
# One-time setup on a fresh Ubuntu 24.04 EC2 instance. Run from the repo folder:
#   bash deploy/setup_ec2.sh
set -e
sudo apt-get update -y
sudo apt-get install -y python3-venv python3-pip git tmux chrony
sudo systemctl enable --now chrony            # accurate clock (latency numbers depend on it)
python3 -m venv ~/venv
~/venv/bin/pip install -r requirements.txt
grep -q "venv/bin/activate" ~/.bashrc || echo 'source ~/venv/bin/activate' >> ~/.bashrc
mkdir -p ~/.kalshi && chmod 700 ~/.kalshi
grep -q KALSHI_PRIVATE_KEY_PATH ~/.bashrc || cat >> ~/.bashrc <<'B'
export KALSHI_API_KEY_ID="$(cat ~/.kalshi/keyid 2>/dev/null)"
export KALSHI_PRIVATE_KEY_PATH=~/.kalshi/key.pem
B
echo
echo "Done. Next:"
echo "  1. put your NEW Kalshi key id in ~/.kalshi/keyid and the private key in ~/.kalshi/key.pem; chmod 600 both"
echo "  2. bash deploy/kalshi_ping.sh      (how close you are to Kalshi)"
echo "  3. install Claude Code:  curl -fsSL https://claude.ai/install.sh | bash"
echo "  4. tmux new -s claude    then, in this folder:  claude remote-control"
