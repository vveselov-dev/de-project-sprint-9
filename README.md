# Yandex Data Engineering Sprint 9 — Guest Tagging DWH

## 1. Business Objective

Build an extensible data warehouse for analyzing guest orders. The CDM layer contains two marts:
- order count by product for each user;
- order count by product category for each user.

The warehouse architecture consists of STG, DDS, and CDM layers. Data arrives through two channels: order events via Kafka and reference data via Valkey. The warehouse is implemented in PostgreSQL, processing services are written in Python, and the services are deployed to Kubernetes. Kafka is used for inter-service communication.

## 2. Architecture and Data Flow

```text
Order Source
      |
      v
Kafka: order-service_orders
      |
      v
STG Service (Python / Kubernetes)
  1. Reads an order event
  2. Saves the original event to stg.order_events
  3. Retrieves user and restaurant/menu data from Valkey
  4. Enriches order items with product names and categories
      |
      v
Kafka: stg-service-orders
      |
      v
DDS Service (Python / Kubernetes)
  1. Reads enriched orders
  2. Loads the Data Vault: hubs, links, and satellites
  3. Publishes an event for CDM
      |
      v
Kafka: dds-service-orders
      |
      v
CDM Service (Python / Kubernetes)
  1. Reads DDS messages
  2. Skips orders with status CANCELLED
  3. Registers order_id for idempotency
  4. Updates both marts in a single PostgreSQL transaction
      |
      v
PostgreSQL: cdm.user_product_counters
             cdm.user_category_counters
      |
      v
Yandex DataLens (dashboards)
```

STG retrieves reference data for users, restaurants, and menus from Valkey. PostgreSQL stores the STG, DDS, and CDM layers.

## 3. DWH Layers

### STG

The `stg.order_events` table stores the incoming event:
- `id` — technical identity column;
- `object_id` — event/order identifier;
- `payload` — original JSON payload;
- `object_type` — object type;
- `sent_dttm` — event submission time provided by the source.

STG preserves the original data before enrichment. After retrieving reference data, the service creates an enriched message and publishes it to `stg-service-orders`.

### DDS — Data Vault

Main hubs:
- `dds.h_user` — user;
- `dds.h_product` — product/item;
- `dds.h_category` — category;
- `dds.h_restaurant` — restaurant;
- `dds.h_order` — order.

Main links:
- `dds.l_order_user`;
- `dds.l_order_product`;
- `dds.l_product_restaurant`;
- `dds.l_product_category`.

Satellites store descriptive and changeable attributes:
- `dds.s_user_names`;
- `dds.s_product_names`;
- `dds.s_restaurant_names`;
- `dds.s_order_cost`;
- `dds.s_order_status`.

The tables use surrogate UUID keys, `load_dt`, and `load_src`. Satellites also include hashdiff fields and maintain history using `load_dt`.

### CDM

`cdm.user_product_counters`:
- `user_id`;
- `product_id`;
- `product_name`;
- `order_cnt`;
- technical identity column `id`;
- unique key on `(user_id, product_id)`.

`cdm.user_category_counters`:
- `user_id`;
- `category_id`;
- `category_name`;
- `order_cnt`;
- technical identity column `id`;
- unique key on `(user_id, category_id)`.

`order_cnt` represents the number of orders by a user that contain the corresponding product or category. Repeated occurrences of the same product or category within one order are counted once, not by item quantity.

The additional `cdm.processed_orders` table stores processed `order_id` values and provides CDM idempotency.

## 4. CDM Processing Logic and Reliability

- `MessageProcessor` validates the message and filters out `CANCELLED` orders.
- `CDMLoader` validates the payload, user, and product list.
- Repeated instances of the same product within an order are deduplicated.
- Conflicting names or categories for the same `product_id` within a message result in an error.
- An order is registered in `cdm.processed_orders` using `ON CONFLICT DO NOTHING RETURNING`.
- If the order has already been registered, the marts are not updated again.
- Order registration and updates to both marts are performed in one PostgreSQL transaction.
- The transaction is rolled back if an error occurs.
- The Kafka offset is committed synchronously only after successful message processing.

This provides an at-least-once delivery approach with idempotent writes to PostgreSQL. Kafka and PostgreSQL do not participate in a shared distributed transaction.

## 5. Deployment

The services are deployed to Kubernetes using Helm:
- `stg-service`;
- `dds-service`;
- `cdm-service`.

Namespace:
`ep-namespace-bd545045b5354d5eb145bd92-g1`

Container images are stored in Yandex Container Registry. In the current environment, services use Kafka and PostgreSQL settings and a Kafka CA certificate provided through Kubernetes ConfigMaps and Secrets.

Check deployment status:

```powershell
$ns = "ep-namespace-bd545045b5354d5eb145bd92-g1"

kubectl get deployments -n $ns
kubectl get pods -n $ns

kubectl rollout status deployment/stg-service -n $ns
kubectl rollout status deployment/dds-service -n $ns
kubectl rollout status deployment/cdm-service -n $ns
```

View logs:

```powershell
kubectl logs deployment/stg-service -n $ns --since=10m
kubectl logs deployment/dds-service -n $ns --since=10m
kubectl logs deployment/cdm-service -n $ns --since=10m
```

CDM can be temporarily stopped for manual mart rebuilding:

```powershell
kubectl scale deployment cdm-service --replicas=0 -n $ns
```

After maintenance, start it again:

```powershell
kubectl scale deployment cdm-service --replicas=1 -n $ns
```

Stopping CDM does not delete PostgreSQL data. The Kafka consumer resumes reading after restart using its saved offset and consumer group settings.

## 6. Data Quality Checks

The following checks were performed against the running data stream:

1. The number of rows in `cdm.processed_orders` was compared with orders in `dds.h_order`.
2. User links, product links, and order statuses were checked.
3. CDM product counters were compared with `COUNT(DISTINCT order_id)` from DDS for each user–product pair.
4. CDM category counters were similarly compared with DDS for each user–category pair.
5. Uniqueness of `order_id` in `processed_orders` and uniqueness of key pairs in the marts were verified.
6. Current CANCELLED orders were checked for presence in the CDM registry.
7. Duplicate product links within an order were checked.

In the latest validation run, product and category checks showed zero mismatched pairs, and the expected and actual counter totals matched. One validation snapshot contained 30,316 processed orders. The stream continued running, so the values have changed since that snapshot.

## 7. Local Build and Image Publishing

Run commands from the repository root. Example CDM image build:

```powershell
docker build -t cr.yandex/<registry-id>/cdm_service:<tag> services/cdm-service
docker push cr.yandex/<registry-id>/cdm_service:<tag>
```

Then update the image tag in `services/cdm-service/app/values.yaml` and run Helm upgrade:

```powershell
helm upgrade --install --rollback-on-failure cdm-service services/cdm-service/app -n $ns
```

The same workflow applies to STG and DDS using their respective chart directories and image repositories.

## 8. Security and Operational Notes

- Do not store real passwords or tokens in Git, README files, Docker images, or plain Helm values.
- Store secrets in Kubernetes Secrets and non-sensitive parameters in ConfigMaps.
- Before rerunning DDL, check for `DROP TABLE` statements. The project DDL contains destructive commands that may delete existing data.
- The CDM consumer stops when message processing fails; the offset is not committed, and the message will be retried after recovery. A DLQ and automated retry policy are not implemented in the current version.
- The current Kubernetes namespace has a 1 GiB memory quota. Service resource requests/limits were reduced to 256 MiB per container to run STG, DDS, and CDM together.

## 9. Repository Structure

```text
repo/
├── SQL/                         # STG, DDS, and CDM DDL
├── services/
│   ├── sprint-9-sample-service/
│   │   └── service_stg/         # STG source, Dockerfile, Helm chart
│   ├── dds-service/             # DDS Python service, Dockerfile, Helm chart
│   └── cdm-service/              # CDM Python service, Dockerfile, Helm chart
├── lessons/                      # Course materials
├── .gitignore
├── .env.example
└── README.md
```

## 10. Known Limitations and Further Development

- The DDS `s_user_names` satellite DDL contains `userlogin NOT NULL`, but the enriched order message only provides the user ID and name. A separate source or a change to the message contract/DDL is required to populate the login.
- The source payload contains product price and quantity, but the current DDS model does not have a dedicated satellite for these attributes.
- The consumer stops when a single message fails. For more resilient operation, retries with backoff, a DLQ, and consumer lag monitoring could be added.
- The CDM marts can be extended, and additional data quality checks, automated validation, and DataLens dashboards can be implemented.

---

**Status:** STG, DDS, and CDM are deployed to Kubernetes. Stream processing and CDM consistency checks against DDS have been validated on the current dataset.
