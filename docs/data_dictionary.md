
# Data Dictionary

## 1. Overview

This document describes the core datasets used in the EV Charging & Fleet Intelligence Platform.

The platform processes five primary business entities:

1. Customers
2. Vehicles
3. Charging Stations
4. Charging Sessions
5. Transactions

These datasets are ingested from Azure SQL Database into the Bronze layer, transformed in Silver, and modeled into analytics-ready Gold datasets using dbt.

---

## 2. Source Tables

### 2.1 Customers

**Source table:** `customers`

**Description:** Stores customer information associated with EV charging activities.

| Column | Description |
|---|---|
| customer_id | Unique identifier for each customer |
| customer_name | Customer's name |
| email | Customer email address |
| phone | Customer contact number |
| city | Customer's city |

**Primary Key:** `customer_id`

**Usage:**
- Customer-level analytics
- Customer segmentation
- Historical customer attribute tracking using SCD Type 2

### 2.2 Vehicles

**Source table:** `vehicles`

**Description:** Stores vehicle details associated with registered customers.

| Column | Description |
|---|---|
| vehicle_id | Unique identifier for each vehicle |
| customer_id | Customer associated with the vehicle |
| vehicle_model | Model of the electric vehicle |
| manufacturer | Vehicle manufacturer |
| battery_capacity | Battery capacity of the vehicle |

**Primary Key:** `vehicle_id`

**Relationship:** `customer_id` references the Customers entity.

**Usage:**
- Vehicle utilization analysis
- Customer-to-vehicle relationships
- Fleet-level reporting

### 2.3 Charging Stations

**Source table:** `charging_stations`

**Description:** Stores information about EV charging infrastructure.

| Column | Description |
|---|---|
| station_id | Unique identifier for each charging station |
| station_name | Name of the charging station |
| city | City where the station is located |
| location | Station location details |
| charger_type | Type of charging connector or charger |
| power_output | Charging station power output |

**Primary Key:** `station_id`

**Usage:**
- Station utilization analysis
- Geographic charging analysis
- Charging infrastructure performance

### 2.4 Charging Sessions

**Source table:** `charging_sessions`

**Description:** Stores individual EV charging session records.

| Column | Description |
|---|---|
| session_id | Unique identifier for each charging session |
| customer_id | Customer associated with the session |
| vehicle_id | Vehicle used during the session |
| station_id | Charging station used |
| start_time | Charging session start timestamp |
| end_time | Charging session end timestamp |
| energy_consumed | Energy consumed during the session |
| charging_cost | Cost associated with the session |

**Primary Key:** `session_id`

**Relationships:**
- `customer_id` references Customers.
- `vehicle_id` references Vehicles.
- `station_id` references Charging Stations.

**Usage:**
- Charging behavior analysis
- Energy consumption reporting
- Session duration and cost analysis

### 2.5 Transactions

**Source table:** `transactions`

**Description:** Stores payment and transaction information associated with charging activities.

| Column | Description |
|---|---|
| transaction_id | Unique identifier for each transaction |
| session_id | Charging session associated with the transaction |
| customer_id | Customer associated with the transaction |
| transaction_date | Date and time of the transaction |
| amount | Transaction amount |
| payment_method | Payment method used |
| transaction_status | Status of the transaction |

**Primary Key:** `transaction_id`

**Relationships:**
- `session_id` references Charging Sessions.
- `customer_id` references Customers.

**Usage:**
- Revenue reporting
- Payment analysis
- Transaction reconciliation

---

## 3. Entity Relationships

The primary relationships between the source entities are:

```text
Customers
   |
   | customer_id
   |
   +---------- Vehicles
   |              |
   |              | vehicle_id
   |              |
   +---------- Charging Sessions -------- Charging Stations
   |              |
   |              | session_id
   |              |
   +---------- Transactions
```

### Relationship Summary

| Parent Entity | Child Entity | Relationship |
|---|---|---|
| Customers | Vehicles | One-to-Many |
| Customers | Charging Sessions | One-to-Many |
| Vehicles | Charging Sessions | One-to-Many |
| Charging Stations | Charging Sessions | One-to-Many |
| Charging Sessions | Transactions | One-to-Many |

---

## 4. Data Lake Layers

| Layer | Schema | Purpose |
|---|---|---|
| Bronze | `bronze` | Stores ingested source data |
| Silver | `silver` | Stores cleaned, validated, and transformed data |
| Gold | `gold` | Stores business-ready analytical models |

### Bronze Layer
- Raw source data ingestion
- Source-level data preservation
- Initial data availability for downstream processing

### Silver Layer
- Data cleansing and standardization
- Duplicate handling
- Null and quality validation
- Delta Lake MERGE operations
- Customer SCD Type 2 history tracking

### Gold Layer
- Analytics-ready dbt models
- Business-level aggregations
- Reporting and dashboard datasets

---

## 5. Streaming Data

The platform also processes real-time EV charging telemetry through Azure Event Hubs.

**Event Hub:** `ev-charging-telemetry`

Telemetry events represent real-time charging activity and are processed using Spark Structured Streaming.

Typical telemetry attributes include:

| Attribute | Description |
|---|---|
| vehicle_id | Vehicle generating the event |
| station_id | Charging station associated with the event |
| event_timestamp | Timestamp when the event occurred |
| battery_level | Vehicle battery level |
| charging_power | Current charging power |
| energy_consumed | Energy consumed during charging |

The streaming pipeline is maintained separately from the batch ingestion pipeline.

---

## 6. Data Quality Considerations

The platform applies data quality checks during transformation:

- Primary key uniqueness
- Null validation for critical identifiers
- Duplicate record handling
- Data type standardization
- Timestamp consistency
- Referential integrity considerations
- dbt model and relationship tests

---

## 7. Notes

- Column descriptions represent the logical data model and should be aligned with the actual source schema.
- Streaming attributes describe the expected telemetry event structure.
- The Bronze, Silver, and Gold layers separate ingestion, transformation, and analytical responsibilities.
