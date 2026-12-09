# SOLANA_BLOCKCHAIN_ENGINEERING — turpial-pay-prediction-settlement-agent-service

- **Component:** `turpial-pay-prediction-settlement-agent-service`
- **Blockchain Boundary:** Async settlement agent loop + PostgreSQL / Kafka event boundary
- **Security Rule:** Never store or expose end-user private keys in off-chain components; enforce human-in-the-loop signing.
