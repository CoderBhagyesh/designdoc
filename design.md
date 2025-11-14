# Clix Web Pop Rule Engine - Design Document

**Version:** 1.0  
**Date:** November 13, 2025  
**Project Type:** .NET 8.0 Worker Service  
**Target Framework:** net8.0

---

## Table of Contents

1. [Executive Summary](#executive-summary)
2. [System Architecture](#system-architecture)
3. [Component Overview](#component-overview)
4. [Data Models](#data-models)
5. [Configuration](#configuration)
6. [Message Flow](#message-flow)
7. [Business Logic](#business-logic)
8. [Database Schema](#database-schema)
9. [Deployment](#deployment)
10. [Error Handling & Logging](#error-handling--logging)
11. [Dependencies & Technologies](#dependencies--technologies)

---

## Executive Summary

The **Clix Web Pop Rule Engine** is a distributed, event-driven worker service that processes user events from Redpanda (Kafka-compatible message broker) to determine which marketing campaigns should be displayed to users. The service:

- Subscribes to Redpanda topics for incoming user events
- Evaluates campaigns against scheduling rules, activity filters, and content settings
- Produces targeted pop-up display messages to outgoing Redpanda topics
- Runs as a containerized .NET 8.0 Worker Service
- Connects to MySQL databases for configuration and campaign data

**Key Purpose:** Enable real-time, rule-based delivery of web pop-ups to users based on their activity and campaign eligibility criteria.

---

## System Architecture

### High-Level Architecture

```
┌─────────────────┐
│  User Events    │
│  (Redpanda)     │
└────────┬────────┘
         │
         ▼
┌──────────────────────────────────────┐
│  Rule Engine Worker Service          │
│  ┌────────────────────────────────┐  │
│  │ RuleEngineWorkerService        │  │
│  │ (Message Consumer)             │  │
│  └────────┬───────────────────────┘  │
│           │                           │
│  ┌────────▼───────────────────────┐  │
│  │ CampaignHandler                │  │
│  │ (Rules Evaluation)             │  │
│  └────────┬───────────────────────┘  │
│           │                           │
│  ┌────────▼───────────────────────┐  │
│  │ DataAccess Repository          │  │
│  │ (Database Access)              │  │
│  └────────────────────────────────┘  │
└────┬─────────────────────────┬───────┘
     │                         │
     ▼                         ▼
┌──────────────┐          ┌──────────────┐
│ MySQL Master │          │ MySQL Program│
│ (Programs)   │          │ (Campaigns)  │
└──────────────┘          └──────────────┘
     ▲                         ▲
     │                         │
     └──────────────┬──────────┘
                    │
            ┌───────▼──────┐
            │ Pop Display  │
            │ (Redpanda)   │
            └──────────────┘
```

### Service Layers

```
┌─────────────────────────────────────────┐
│           Presentation Layer            │
│  (Kafka Message Input/Output)           │
├─────────────────────────────────────────┤
│           Business Logic Layer          │
│  • Campaign Rule Evaluation             │
│  • Scheduling Verification              │
│  • User Segment Matching                │
│  • Content Assembly                     │
├─────────────────────────────────────────┤
│           Data Access Layer             │
│  • DataAccess Repository                │
│  • Database Connections                 │
│  • Query Execution                      │
├─────────────────────────────────────────┤
│           Infrastructure Layer          │
│  • Dependency Injection                 │
│  • Configuration Management             │
│  2 • Logging & Diagnostics                │
│  • Worker Service Host                  │
└─────────────────────────────────────────┘
```

---

## Component Overview

### 1. **RuleEngineWorkerService** (Workers/RuleEngineWorkerService.cs)

**Purpose:** Main application entry point and message consumer orchestrator.

**Responsibilities:**
- Initialize and manage Redpanda consumer
- Subscribe to configured topics from database
- Listen for incoming messages continuously
- Deserialize JSON messages into `CampaignEvent` objects
- Route messages to appropriate campaign handler
- Commit consumed messages after successful processing
- Implement graceful shutdown and error recovery

**Key Methods:**
- `ExecuteAsync(CancellationToken)` - Main worker loop
- `GenerateFallbackOutgoingTopic(string)` - Create default output topic names

**Dependencies:**
- `IDataAccess` - Retrieve program configurations
- `ICampaignHandler` - Process events
- `IConfiguration` - Application settings
- Kafka Consumer - Message consumption
- `ILogger<RuleEngineWorkerService>` - Logging

**Features:**
- Dynamic topic subscription based on database configuration
- Automatic offset management with manual commit
- Robust error handling for JSON parsing and Kafka errors
- Support for multiple programs and websites in a single instance
- Fallback topic naming convention (e.g., `topic-in` → `topic-out`)

---

### 2. **CampaignHandler** (Services/CampaignHandler.cs)

**Purpose:** Core business logic for campaign rule evaluation and pop-up generation.

**Responsibilities:**
- Fetch active campaigns for a given website and database
- Evaluate each campaign against user event
- Check campaign scheduling constraints
- Match user activity against campaign segments
- Build pop-up display payloads
- Produce messages to Redpanda output topics

**Key Methods:**
- `HandleEventAsync(...)` - Main event processing logic
- `IsCampaignActive(SchedulingSettings, DateTime)` - Schedule validation
- `GetIstEventTime(object?)` - Timestamp normalization

**Business Logic Flow:**

```
1. Event Received
   ↓
2. Skip if event_name == "campaign_clicked"
   ↓
3. Fetch Active Campaigns (from program DB)
   ↓
4. For Each Campaign:
   a) Parse Scheduling JSON
   b) Check if campaign is active (start_date ≤ today ≤ end_date)
   c) Parse User Segments JSON
   d) Check if event_name matches any activity in segments
   e) If all checks pass:
      - Extract HTML content
      - Extract URLs to show on
      - Build payload JSON
      - Produce to Kafka output topic
```

**Timestamp Handling:**
- Handles multiple timestamp formats:
  - Unix milliseconds (long)
  - ISO 8601 strings
  - JsonElement structures
- Converts all timestamps to IST (India Standard Time)
- Falls back to current UTC time if parsing fails

---

### 3. **DataAccess** (Repositories/DataAcess.cs)

**Purpose:** Centralized database access and query execution.

**Responsibilities:**
- Execute queries against MySQL Master database
- Execute queries against MySQL Program databases
- Manage connection strings and connection pooling
- Use Dapper ORM for efficient query execution

**Key Methods:**
- `GetProgramDetailsAsync()` - Retrieve all active programs and their Redpanda configurations
- `GetActiveCampaignsAsync(dbName, websiteUrl)` - Fetch campaigns for a website
- `GetProgramDataByTopic(list, topic)` - Find program by incoming topic
- `ExecuteAsync(connStr, sql, param)` - Execute arbitrary SQL

**Connection Management:**
- **Master Connection:** Fixed connection to central program registry
- **Program Connection:** Dynamic connections to program-specific databases
  - Template: `ProgramConnection` with database name placeholder
  - Each program has its own database instance

**Query Optimization:**
- Uses Dapper for minimal overhead
- Connection pooling enabled
- Connection timeout: 60 seconds
- Command timeout: 120 seconds
- Keep-alive: 30 seconds

---

### 4. **Configuration Classes**

#### **RedpandaSettings** (Configuration/RedpandaSettings.cs)
```csharp
public class RedpandaSettings
{
    public string Servers { get; set; } // Bootstrap servers
}
```
- Holds Redpanda broker configuration
- Bound from `appsettings.json` → `Redpanda` section

#### **QuerySettings** (Configuration/QuerySettings.cs)
```csharp
public class QuerySettings
{
    public MySqlSettings MasterConnection { get; set; }
    public RisingWaveSettings ProgramConnection { get; set; }
}
```
- Holds SQL query templates
- Bound from `appsettings.json` → `Queries` section
- Supports parameterized queries

#### **DBHelper** (Helper/DBHelper.cs)
- Singleton factory for MySQL connections
- Thread-safe connection management
- Connection string property injection

---

## Data Models

### **CampaignEvent** (Models/CampaignEvent.cs)
**Incoming message format from Redpanda**

```csharp
{
    "event_name": "login",           // User activity type
    "timestamp": 1700000000000,      // Unix milliseconds
    "user_session_id": "xyz123"      // Session identifier
}
```

### **CampaignDbo** (Models/Campaign.cs)
**Database representation of campaigns**

```csharp
public class CampaignDbo
{
    public string campaign_id;
    public string website;
    public string scheduling;              // JSON
    public string user_segment_settings;   // JSON
    public string where_to_show;           // JSON
    public string content_settings;        // JSON
}
```

#### **Nested JSON Structures:**

**SchedulingSettings**
```json
{
    "startDateCampaign": "2025-01-01",
    "CampaignEnds": "Never" | "Until",
    "endDateCampaign": "2025-12-31"
}
```

**UserSegment**
```json
[
    { "Activity": "login" },
    { "Activity": "purchase" },
    { "Activity": "page_view" }
]
```

**WhereToShowSettings**
```json
{
    "URL": [
        { "Value": "https://example.com/page1" },
        { "Value": "https://example.com/page2" }
    ]
}
```

**ContentSettings**
```json
{
    "HtmlCode": "<div>...</div>",
    "WebMessage": "top_center"
}
```

### **ProgramData** (Models/ProgramData.cs)
**Program configuration from Master database**

```csharp
public class ProgramData
{
    public string redpanda_incoming;    // Topic to subscribe to
    public string redpanda_outgoing;    // Topic to publish to
    public string website_url;          // Website identifier
    public string cdbname;              // Customer database name
    public string Adbname;              // Analytics database name
    public string rw_schema;            // Schema name
}
```

---

## Configuration

### **appsettings.json** Structure

```json
{
  "ConnectionStrings": {
    "MasterConnection": "server=...;User ID=...;database=neo_testing;...",
    "ProgramConnection": "server=...;user=...;database={0};..."
  },
  "Redpanda": {
    "Servers": "redpanda-0.redpanda.redpanda.svc.cluster.local.:9093"
  },
  "Queries": {
    "MasterConnection": {
      "ProgramMaster": "SELECT ... FROM fact_program_master ..."
    },
    "ProgramConnection": {
      "ActiveCampaigns": "SELECT ... FROM fact_web_pop_master WHERE website='{0}'"
    }
  }
}
```

### **Dependency Injection Configuration** (Program.cs)

```csharp
// Configuration binding
services.Configure<RedpandaSettings>(context.Configuration.GetSection("Redpanda"));
services.Configure<QuerySettings>(context.Configuration.GetSection("Queries"));

// Kafka Producer (Singleton - reusable across messages)
services.AddSingleton<IProducer<Null, string>>(...);

// Data Access (Singleton - thread-safe)
services.AddSingleton<IDataAccess, DataAccess>();

// Campaign Handler (Scoped - new instance per message)
services.AddScoped<ICampaignHandler, CampaignHandler>();

// TimeZone (Singleton - IST for India)
services.AddSingleton<TimeZoneInfo>(...);

// Worker Service
services.AddHostedService<RuleEngineWorkerService>();
```

**Lifetime Justification:**
- **Singleton Services:** Kafka producer, DataAccess (thread-safe), TimeZone info
- **Scoped Services:** CampaignHandler (isolated per message processing)

---

## Message Flow

### **Incoming Message Flow**

```
1. Redpanda Message
   Topic: "campaign-events-in"
   Format: JSON { event_name, timestamp, user_session_id }
   │
2. RuleEngineWorkerService.ExecuteAsync()
   - Consume message
   - Parse JSON → CampaignEvent
   │
3. Create DI Scope
   - Get CampaignHandler instance
   - Get ProgramData for topic
   │
4. CampaignHandler.HandleEventAsync()
   - Fetch active campaigns
   - Evaluate each campaign
   - Build pop-up payload
   │
5. Kafka Producer
   - Serialize payload to JSON
   - Produce to output topic
   │
6. Consumer Commit
   - Acknowledge message consumption
   - Update offset
```

### **Outgoing Message Format**

```json
{
  "campaign_id": "CAMP001",
  "customertype": "Target",
  "html": "https://res.shopster.chat/clix/erdemo/WebPopFiles/WEBPOP_7_05-05-2025_06:34:27.html",
  "position": "top_center",
  "show_pop_anywhere": true,
  "specific_urls": ["https://example.com/page1"],
  "timestamp": "2025-11-13 14:30:45",
  "user_session_id": "xyz123"
}
```

---

## Business Logic

### **Campaign Evaluation Rules**

A campaign is **displayed** to a user if ALL of the following conditions are met:

#### **1. Schedule Validation**
```csharp
bool IsActive(schedule)
{
    // Start date must exist
    if (schedule.StartDateCampaign is null) return false;
    
    // Current date must be >= start date
    if (today < startDate) return false;
    
    // If end date exists, current date must be <= end date
    if (today > endDate && endDate != "Never") return false;
    
    return true;
}
```

#### **2. Event Matching**
```csharp
bool EventMatches(campaign, incomingEvent)
{
    // Extract activities from user_segment_settings
    var activities = campaign.user_segment_settings
        .activities
        .select(a => a.Activity)
        .toList();
    
    // Check if incoming event_name is in activities list
    return activities.contains(incomingEvent.EventName);
}
```

**Special Case:** Events with `event_name == "campaign_clicked"` are **skipped entirely** (not evaluated).

#### **3. Content Extraction**
- HTML code from `content_settings.HtmlCode`
- Position from `content_settings.WebMessage`
- URLs from `where_to_show.URL[].Value`

### **Timezone Handling**

- All events converted to **IST (India Standard Time)**
- Current date comparisons use IST date only
- Schedule dates parsed from campaign JSON (assumed IST)
- Outgoing message timestamp formatted as ISO string in IST

---

## Database Schema

### **Master Database** (neo_testing)

#### **fact_program_master**
```sql
CREATE TABLE fact_program_master (
    programid INT PRIMARY KEY,
    cdbname VARCHAR(255),           -- Customer DB name
    adbname VARCHAR(255),           -- Analytics DB name
    isactive CHAR(1)                -- '1' for active
);
```

#### **fact_web_url_master**
```sql
CREATE TABLE fact_web_url_master (
    programid INT,
    website_url VARCHAR(255),       -- Website identifier
    redpanda_broker_ip VARCHAR(255),
    redpanda_incoming VARCHAR(255), -- Topic to consume
    redpanda_outgoing VARCHAR(255), -- Topic to produce
    rw_schema VARCHAR(255),
    url_type VARCHAR(50),           -- 'Website', etc.
    show_web_pop CHAR(1),           -- '1' to enable
    isactive CHAR(1)                -- '1' for active
);
```

**Query:**
```sql
SELECT fpm.cdbname, fpm.adbname, fwum.* 
FROM fact_program_master fpm
INNER JOIN fact_web_url_master fwum 
  ON fpm.programid = fwum.programid
WHERE fpm.isactive = '1' 
  AND fwum.isactive = '1' 
  AND fwum.url_type = 'Website'
  AND fwum.show_web_pop = '1'
```

### **Program Databases** (dynamic per program)

#### **fact_web_pop_master**
```sql
CREATE TABLE fact_web_pop_master (
    campaign_id VARCHAR(255) PRIMARY KEY,
    website VARCHAR(255),           -- Website identifier
    scheduling JSON,                -- SchedulingSettings
    user_segment_settings JSON,     -- UserSegment[]
    where_to_show JSON,             -- WhereToShowSettings
    content_settings JSON           -- ContentSettings
);
```

**Query:**
```sql
SELECT campaign_id, website, scheduling, user_segment_settings, 
       where_to_show, content_settings 
FROM fact_web_pop_master 
WHERE website = '{0}'  -- Website URL parameter
```

---

## Deployment

### **Docker Configuration** (Dockerfile)

```dockerfile
# Build Stage
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /build
COPY . .
RUN dotnet restore
RUN dotnet publish -c Release -o /published ClixWebPopRuleEngine.csproj

# Runtime Stage
FROM mcr.microsoft.com/dotnet/aspnet:8.0
ENV TZ=Asia/Kolkata
ENV ASPNETCORE_URLS=http://+:80
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone
WORKDIR /app
COPY --from=build /published .
ENTRYPOINT [ "dotnet", "ClixWebPopRuleEngine.dll" ]
```

**Key Features:**
- Multi-stage build for minimal image size
- IST timezone configuration
- ASP.NET 8.0 runtime base image
- Worker service entry point

### **Kubernetes Deployment** (manifests/deployment.yml)

Deployment configuration for running in Kubernetes cluster with Redpanda service discovery.

**Features:**
- Service discovery: `redpanda-0.redpanda.redpanda.svc.cluster.local.:9093`
- Environment variables for configuration
- Resource limits and requests
- Readiness/liveness probes

---

## Error Handling & Logging

### **Error Handling Strategy**

**Level 1 - Worker Loop Errors (RuleEngineWorkerService)**
```
ConsumeException: Logged and loop continues
JsonException: Logged and message skipped
General Exception: Logged and loop continues
OperationCanceledException: Graceful shutdown
```

**Level 2 - Business Logic Errors (CampaignHandler)**
```
JsonException (JSON parsing): Logged
ProduceException (Kafka): Logged
General Exception: Logged and rethrown
```

**Level 3 - Database Errors (DataAccess)**
```
MySqlException: Wrapped in ApplicationException with context
InvalidOperationException: Not wrapped (allowed to bubble up)
```

### **Logging Output**

- **Logger:** `ILogger<T>` via Microsoft.Extensions.Logging
- **Levels:** Information, Warning, Error, Critical
- **Key Log Points:**
  - Worker service startup/shutdown
  - Topic subscriptions
  - Message processing
  - Campaign enqueuing
  - All errors with context

**Example Logs:**
```
INFO: Rule Engine starting...
INFO: Subscribed to topics: campaign-events-in, user-activity-in
INFO: Pop enqueued for campaign CAMP001 to topic campaign-display-out
ERROR: Consume error: Broker transport failure
ERROR: Failed to produce message to topic campaign-display-out: Network error
```

---

## Dependencies & Technologies

### **NuGet Packages**

| Package | Version | Purpose |
|---------|---------|---------|
| `Confluent.Kafka` | 2.12.0 | Redpanda/Kafka client library |
| `Dapper` | 2.1.66 | Micro-ORM for database access |
| `Microsoft.Extensions.Hosting` | 8.0.1 | Worker service framework |
| `MySql.Data` | 9.5.0 | MySQL connector |
| `MySqlConnector` | 2.4.0 | Alternative MySQL driver |
| `Newtonsoft.Json` | 13.0.4 | JSON serialization |
| `Npgsql` | 9.0.4 | PostgreSQL connector (optional) |
| `Microsoft.NET.Sdk.Worker` | - | SDK for worker services |

### **Runtime**
- **.NET:** 8.0
- **OS:** Linux (containerized)
- **Architecture:** x64, ARM64

### **External Services**
- **Redpanda Cluster:** Message broker
- **MySQL Master Database:** Program configuration
- **MySQL Program Databases:** Campaign and website data

---

## Appendix: Quick Reference

### **Key Classes**
- `RuleEngineWorkerService` - Main worker orchestrator
- `CampaignHandler` - Campaign rule evaluation engine
- `DataAccess` - Database access layer
- `CampaignEvent` - Incoming event model
- `CampaignDbo` - Campaign data model
- `ProgramData` - Program configuration model

### **Configuration Sections**
- `ConnectionStrings.MasterConnection` - Master DB
- `ConnectionStrings.ProgramConnection` - Program DB template
- `Redpanda.Servers` - Kafka brokers
- `Queries.MasterConnection.ProgramMaster` - Program query
- `Queries.ProgramConnection.ActiveCampaigns` - Campaign query

### **Important Constants**
- Skip Event: `"campaign_clicked"`
- Consumer Group: `"test"`
- Auto Offset Reset: `Latest`
- Default Timezone: `"India Standard Time"` (IST)

### **Topic Naming Convention**
- Incoming: `{programid}-in` (e.g., `campaign-events-in`)
- Outgoing: `{programid}-out` (e.g., `campaign-display-out`)

---

**Document End**

