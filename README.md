# Payments Platform (layer 1 of the build)

    docker compose up --build

    curl -i -X POST localhost:8000/payments \
      -H 'Content-Type: application/json' \
      -H 'Idempotency-Key: order-1001' -H 'X-Client-Id: shop-1' \
      -d '{"order_id":"ORD-1","payer_account":"alice","payee_account":"bob","amount_minor":5000,"currency":"INR"}'

Run the curl twice: same id, and `idempotent-replayed: true` the second time.

Watch the event arrive:

    docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:9092 --topic payments.created --from-beginning

Tests need a throwaway database (they TRUNCATE tables):

    docker compose up -d postgres
    docker compose exec postgres createdb -U postgres payments_test
    python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
    pip install -r requirements-dev.txt
    pytest

<img width="523" height="291" alt="image" src="https://github.com/user-attachments/assets/f502959d-d685-4383-8724-4e4bf2275c91" />
<img width="415" height="410" alt="image" src="https://github.com/user-attachments/assets/473fece8-167b-4729-b504-05fa07d4fabd" />
<img width="406" height="296" alt="image" src="https://github.com/user-attachments/assets/758b62c9-5a36-4e3b-9dfc-0f51ca828942" />


Study guide: docs/LAYER1.md. Plan: docs/PLAN.md.
