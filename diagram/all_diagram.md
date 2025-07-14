# Main diagram
```mermaid
---
config:
  look: classic
  layout: dagre
  theme: redux
---
flowchart LR
    Start["MIC Device"] -- mqtt --> Stop["A: Mqtt to Kafka<br>python"]
    Stop --> n1["Kafka"]
    n1 --> n2["B: Kafka to Database<br>python"] & n4["clickhouse"] & n7["realtime API"]
    n2 --> n3["Database"]
    n8["HMI (GOT)"] --> Start
    n4 --> n6["Rest API"]

    Start@{ shape: rounded}
    Stop@{ shape: rounded}
    n1@{ shape: cyl}
    n2@{ shape: rounded}
    n4@{ shape: rounded}
    n7@{ shape: rounded}
    n3@{ shape: cyl}
    n8@{ shape: rounded}
    n6@{ shape: rounded}
```
***
## A: Mqtt to Kafka
```mermaid
---
config:
  look: classic
  layout: dagre
  theme: redux
---
flowchart TD
    n1(["start"]) --> n2["subscribe MQTT"]
    n2 --> n8["store msg to queue"]
    n3["check MQTT <br>condition correct ?"] -- yes --> n4["tranform data<br><br>-add kafka topic<br>-add kafka partition<br>-add kafka topic"]
    n3 -- no --> n5(["reject"])
    n8 --> n3
    n4 --> n7["send msg to kafka"]
    n2@{ shape: rounded}
    n8@{ shape: rounded}
    n3@{ shape: rounded}
    n4@{ shape: rounded}
    n7@{ shape: rounded}
```
***
## B: Kafka to Database
```mermaid
---
config:
  look: classic
  layout: dagre
  theme: redux
---
flowchart TD
    n1(["start"]) --> n2["check data type"]
    n2 -- production data --> n3@{ label: "01<span style=\"background-color:\">production data</span>" }
    n2 -- status data --> n4@{ label: "02<span style=\"background-color:\">status data</span>" }
    n2 -- alarm data --> n5@{ label: "03<span style=\"background-color:\">alarm data</span>" }
    n2@{ shape: rounded}
    n3@{ shape: stadium}
    n4@{ shape: stadium}
    n5@{ shape: stadium}
```
***
### 01 production data

```mermaid
---
config:
  look: classic
  layout: elk
  theme: redux
---
flowchart TD
    n1(["start"]) --> n2["check data type"]
    n2 -- production data --> n3["get project params"]
    n3 --> n6["init_project=true<br>&amp;&amp;<br>init_db=true"]
    n6 -- yes --> n7["get kafka params<br><br>1.prev offset<br>2.current offset<br>3.min offset"]
    n6 -- no --> n13(["exit"])
    n7 --> n22@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-params-data.parquet]" }
    n14["current offset &gt; prev offset<br>&amp;&amp;<br>current offset &gt; min offset"] -- yes / have new data --> n15["prev offset &gt; min offset"]
    n15 -- yes --> n16["consume kafka from<br>prev offset --&gt; current offset"]
    n15 -- no --> n17@{ label: "consume kafka from<br style=\"--tw-scale-x:\">min offset --&gt; current offset" }
    n14 -- no /not have new data --> n18(["exit"])
    n22 --> n23@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-params-data.parquet]" }
    n23 --> n14
    n16 --> n24["merge <br>1.kafka topic data<br>2.kafka topic device(mqtt)"]
    n17 --> n24
    n24 --> n65["merge kafka topic device(mqtt)<br>with all mc_no"]
    n25["col[broker] = 1"] -- yes --> n26["col[device_status] = 1"]
    n25 -- no --> n27["col[device_status] = 0"]
    n26 --> n78["Untitled Node"]
    n28["sort data by mc_no and timestamp"] --> n29@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-data-data.parquet]" } & n32["get kafka new offset[data]"]
    n31["get kafka data all"] --> n25
    n32 --> n33@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-offset-data.parquet]" }
    n29 --> n34["check <br>calculate_no"]
    n34 -- "no.1" --> n35@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-data-data.parquet]" }
    n34 -- "no.2" --> n36@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-data-data.parquet]" }
    n34 -- "no.3" --> n37@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-data-data.parquet]" }
    n35 --> n38@{ label: "check<br>cal_factor=''" }
    n38 -- yes --> n39["select top1 data group by mc_no"]
    n38 -- no --> n40["create unique data follow cal_factor"]
    n40 --> n41["data each group &gt; 1 row"]
    n41 -- yes --> n42["select 2nd row"]
    n41 -- no --> n43["select 1st row"]
    n44@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-insert-data.parquet]" } --> n45@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-insert-data.parquet]" }
    n45 --> n46["insert data to mssql database"]
    n46 --> n47["insert to mssql success"]
    n47 -- yes --> n48@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-offset-data.parquet]" }
    n48 --> n50["update new offset in database"]
    n36 --> n74["clean data"]
    n37 --> n64@{ label: "check<br style=\"--tw-scale-x:\">cal_factor=''" }
    n65 --> n31
    n64 -- yes --> n66["select top1 data group by mc_no"]
    n64 -- no --> n67["create unique data follow cal_factor"]
    n67 --> n68["data each group &gt; 1 row"]
    n68 -- yes --> n69["select 2nd row"]
    n68 -- no --> n70["select 1st row"]
    n69 --> n71["get kafka insert data"]
    n66 --> n71
    n70 --> n71
    n73["Untitled Node"] --> n44
    n42 --> n76["Untitled Node"]
    n43 --> n76
    n74 --> n73
    n71 --> n75["merge with external data"]
    n75 --> n73
    n76 --> n73
    n39 --> n76
    n78 --> n28
    n27 --> n78
    n2@{ shape: rounded}
    n3@{ shape: rounded}
    n6@{ shape: diam}
    n7@{ shape: rounded}
    n22@{ shape: rounded}
    n14@{ shape: diam}
    n15@{ shape: diam}
    n16@{ shape: rounded}
    n17@{ shape: rounded}
    n23@{ shape: rounded}
    n24@{ shape: rounded}
    n65@{ shape: rounded}
    n25@{ shape: diam}
    n26@{ shape: rounded}
    n27@{ shape: rounded}
    n78@{ shape: sm-circ}
    n28@{ shape: rounded}
    n29@{ shape: rounded}
    n32@{ shape: rounded}
    n31@{ shape: rounded}
    n33@{ shape: rounded}
    n34@{ shape: diam}
    n35@{ shape: rounded}
    n36@{ shape: rounded}
    n37@{ shape: rounded}
    n38@{ shape: diam}
    n39@{ shape: rounded}
    n40@{ shape: rounded}
    n41@{ shape: diam}
    n42@{ shape: rounded}
    n43@{ shape: rounded}
    n44@{ shape: rounded}
    n45@{ shape: rounded}
    n46@{ shape: rounded}
    n47@{ shape: diam}
    n48@{ shape: rounded}
    n50@{ shape: rounded}
    n74@{ shape: rounded}
    n64@{ shape: diam}
    n66@{ shape: rounded}
    n67@{ shape: rounded}
    n68@{ shape: diam}
    n69@{ shape: rounded}
    n70@{ shape: rounded}
    n71@{ shape: rounded}
    n73@{ shape: start}
    n76@{ shape: sm-circ}
    n75@{ shape: rounded}

```


***
### 02 status data
```mermaid
---
config:
  look: classic
  layout: elk
  theme: redux
---
flowchart TD
    n1(["start"]) --> n2["check data type"]
    n2 -- status data --> n4["get project params"]
    n52["init_project=true<br>&amp;&amp;<br>init_db=true"] -- yes --> n53["get kafka params<br><br>1.prev offset<br>2.current offset<br>3.min offset"]
    n52 -- no --> n54(["exit"])
    n4 --> n52
    n53 --> n55@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-params-status.parquet]" }
    n55 --> n56@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-params-status.parquet]" }
    n57["current offset &gt; prev offset<br>&amp;&amp;<br>current offset &gt; min offset"] -- yes / have new data --> n58["prev offset &gt; min offset"]
    n58 -- yes --> n59["consume kafka from<br>prev offset --&gt; current offset"]
    n58 -- no --> n60@{ label: "consume kafka from<br style=\"--tw-scale-x:\">min offset --&gt; current offset" }
    n57 -- no /not have new data --> n61(["exit"])
    n59 --> n62["merge kafka topic data<br>with<br>kafka topic device(mqtt)"]
    n60 --> n62
    n62 --> n63["get kafka status all"]
    n56 --> n57
    n63 --> n77["col[broker] = 1"]
    n77 -- no --> n80@{ label: "col[status] = 'error'" }
    n80 --> n82["sort data by mc_no and timestamp"]
    n82 --> n83@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-data-status.parquet]" } & n84["get kafka new offset[status]"]
    n83 --> n85@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-data-status.parquet]" }
    n84 --> n86@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-offset-status.parquet]" }
    n85 --> n87["insert data to mssql database"]
    n87 --> n88["insert to mssql success"]
    n88 -- yes --> n89@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-offset-status.parquet]" }
    n89 --> n90["update new offset in database"]
    n77 -- yes --> n91["col[status] = status"]
    n91 --> n82
    n2@{ shape: rounded}
    n4@{ shape: rounded}
    n52@{ shape: diam}
    n53@{ shape: rounded}
    n55@{ shape: rounded}
    n56@{ shape: rounded}
    n57@{ shape: diam}
    n58@{ shape: diam}
    n59@{ shape: rounded}
    n60@{ shape: rounded}
    n62@{ shape: rounded}
    n63@{ shape: rounded}
    n77@{ shape: diam}
    n80@{ shape: rounded}
    n82@{ shape: rounded}
    n83@{ shape: rounded}
    n84@{ shape: rounded}
    n85@{ shape: rounded}
    n86@{ shape: rect}
    n87@{ shape: rounded}
    n88@{ shape: diam}
    n89@{ shape: rounded}
    n90@{ shape: rounded}
    n91@{ shape: rounded}
```

## 03 alarm data
```mermaid
---
config:
  look: classic
  layout: elk
  theme: redux
---
flowchart TD
    n1(["start"]) --> n2["check data type"]
    n2 -- alarm data --> n4["get project params"]
    n52["init_project=true<br>&amp;&amp;<br>init_db=true"] -- yes --> n53["get kafka params<br><br>1.prev offset<br>2.current offset<br>3.min offset"]
    n52 -- no --> n54(["exit"])
    n4 --> n52
    n53 --> n55@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-params-alarm.parquet]" }
    n55 --> n56@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-params-alarm.parquet]" }
    n57["current offset &gt; prev offset<br>&amp;&amp;<br>current offset &gt; min offset"] -- yes / have new data --> n58["prev offset &gt; min offset"]
    n58 -- yes --> n59["consume kafka from<br>prev offset --&gt; current offset"]
    n58 -- no --> n60@{ label: "consume kafka from<br style=\"--tw-scale-x:\">min offset --&gt; current offset" }
    n57 -- no /not have new data --> n61(["exit"])
    n59 --> n62["merge kafka topic data<br>with<br>kafka topic device(mqtt)"]
    n60 --> n62
    n62 --> n63["get kafka status all"]
    n56 --> n57
    n63 --> n77["col[broker] = 1"]
    n77 -- no --> n80@{ label: "col[status] = 'error'" }
    n80 --> n82["sort data by mc_no and timestamp"]
    n82 --> n83@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-data-alarm.parquet]" } & n84["get kafka new offset[status]"]
    n83 --> n85@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-data-alarm.parquet]" }
    n84 --> n86@{ label: "create parquet file<br style=\"--tw-scale-x:\">[kafka-offset-status.parquet]" }
    n85 --> n87["insert data to mssql database"]
    n87 --> n88["insert to mssql success"]
    n88 -- yes --> n89@{ label: "read parquet file<br style=\"--tw-scale-x:\">[kafka-offset-alarm.parquet]" }
    n89 --> n90["update new offset in database"]
    n77 -- yes --> n91["col[status] = status"]
    n91 --> n82
    n2@{ shape: rounded}
    n4@{ shape: rounded}
    n52@{ shape: diam}
    n53@{ shape: rounded}
    n55@{ shape: rounded}
    n56@{ shape: rounded}
    n57@{ shape: diam}
    n58@{ shape: diam}
    n59@{ shape: rounded}
    n60@{ shape: rounded}
    n62@{ shape: rounded}
    n63@{ shape: rounded}
    n77@{ shape: diam}
    n80@{ shape: rounded}
    n82@{ shape: rounded}
    n83@{ shape: rounded}
    n84@{ shape: rounded}
    n85@{ shape: rounded}
    n86@{ shape: rect}
    n87@{ shape: rounded}
    n88@{ shape: diam}
    n89@{ shape: rounded}
    n90@{ shape: rounded}
    n91@{ shape: rounded}
```