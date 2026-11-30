# Microsoft Azure 10-Minute Activation Guide (FinOps-Safe)

Follow these steps 1 day before the DEPI defense to run the entire SmartBuild IoT pipeline live on Microsoft Azure for under $2 total cost, then tear it down cleanly after the presentation.

## 1. Create Resource Group
1. Open [portal.azure.com](https://portal.azure.com) → **Resource groups** → **+ Create**.
2. Name: `rg-smartbuild-iot-depi` | Region: `West Europe` (use the **same region** for all services).

## 2. Create Azure Event Hubs (Streaming Broker)
1. Search **Event Hubs** → **+ Create** → Tier: **Basic** → Namespace: `ehns-smartbuild-iot-01`.
2. Inside the namespace: **Entities → Event Hubs → + Event Hub** → Name: `smart-building-telemetry`.
3. Copy **Primary connection string** from **Shared access policies → RootManageSharedAccessKey** into `.env` under `AZURE_EVENTHUB_CONNECTION_STR=`.

## 3. Create ADLS Gen2 (Bronze / Silver / Gold Data Lake)
1. Search **Storage accounts** → **+ Create** → Name: `stsmartbuildiot01` → **Advanced** tab → Enable **Hierarchical namespace**.
2. Under **Containers**, create container `iot-datalake`.
3. Copy account name & Access Key into `.env` (`AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY`).

## 4. Create Azure SQL Database (Gold Data Warehouse)
1. Search **Azure SQL** → **+ Create** → **SQL databases** → Tier: **Basic (5 DTU)** → Database: `SmartBuildingDW`.
2. Under **Networking**, add your client IP firewall rule.
3. Connect via **SSMS** and execute `sql/schema_azure_sql.sql`.
4. Add `AZURE_SQL_SERVER`, `AZURE_SQL_USERNAME`, `AZURE_SQL_PASSWORD` to `.env`.

## 5. Run Pipeline in Hybrid Mode
Update `.env` to `PIPELINE_MODE=hybrid`, then run:
```bash
python src/simulator/iot_simulator.py --cycles 20 --interval 2 --mode hybrid
python src/batch_etl/batch_etl.py
python src/streaming/stream_processor.py --mode azure