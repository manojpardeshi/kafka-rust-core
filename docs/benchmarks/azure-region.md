# Benchmark Kbr inside one Azure region

The broker and asynchronous producer run on the same Linux VM. PostgreSQL Flexible Server and a Hot LRS Blob container run in the same Azure region. The probe records each repetition’s acknowledged records/s, payload MB/s, enqueue-to-broker-acknowledgment latency (nearest-rank p50 and p99), sample count, and inclusive offset spans. Each repetition uses a fresh single-partition topic and verifies each delivered offset and each stored batch boundary. Latency includes time queued at the producer. Sending 16,384 records in a burst can produce seconds of queueing even when individual requests take milliseconds.

## Qualification status

The in-region Azure run and both live identity gates await approved infrastructure. The November Azure comparison included the network trip from the external host to Central US. [Earlier Azure and Azurite results](../faq.md#azure-blob-and-azurite-benchmark)

On December 2 the measurement code ran against PostgreSQL 17.12 and Azurite on arm64 macOS with broker commit `886653d117501a6b0f095c9e5d967a17a2d6569f`. Three runs each confirmed offsets 0–16,383 in the delivery reports and catalog. The median run throughput was 7,261 records/s, and the medians of the three per-run p50 and p99 latencies were 1,119 ms and 2,202 ms. [Raw emulator output](2026-12-02-azurite-probe.txt)

## Disposable resource request

Allow up to two hours in **Central US**, in one newly created, exclusively owned resource group. Use a Linux Standard_D2as_v5 VM (2 vCPU, 8 GiB, 32 GiB Standard SSD OS disk), PostgreSQL 17 Flexible Server on Standard_B2ms (2 vCores, burstable, 32 GiB, HA off) and a Standard GPv2 Hot LRS account. Record any SKU changes before comparing results. Restrict SSH to the operator IP; allow PostgreSQL ingress only from the VM. Use the same zone for compute and database if available and record the placement. The VM's Kafka, relay and client connections stay on loopback.

December 2 Central US consumption rates in USD were $0.0972/hour for the VM and $0.15368/hour for the B2ms database compute meter. Two hours is about $0.50 combined. The OS disk is $2.40/month and PostgreSQL storage is $0.13/GB-month (about $0.02 combined for two hours, prorating at 730 hours/month). Hot LRS costs $0.05 per 10,000 writes, $0.004 per 10,000 reads and $0.0184/GB-month at the first tier. This workload writes about 48 MiB of value payload plus probe records. Allow roughly **$0.55–$1 before tax** for two hours including light I/O and a temporary public IP. Request a **$2 spending allowance** with teardown after two hours or on any earlier terminal failure. This is an estimate; prolonged allocation and teardown delays can increase cost. [Azure Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices)

## Prepare the disposable environment

1. Give the VM a system-assigned identity and attach one newly created user-assigned identity. Create the dedicated storage account with `--allow-shared-key-access false`. Create one private container using the management plane or Entra credentials. At the container resource ID (`$ACCOUNT_ID/blobServices/default/containers/$CONTAINER`), assign each principal the **Storage Blob Data Contributor** role. Allow role assignments to propagate. Create a fresh PostgreSQL database owned by the benchmark login. Keep PostgreSQL TLS enforcement enabled. Record the database's commit timestamp setting with the results.
2. On the VM install Git, OpenSSL, jq, curl, stunnel4, system CA certificates, PostgreSQL client tools, Python with venv, JDK 21 and Maven. Create `~/kbr-venv` and install `confluent-kafka==2.16.2` and `psycopg[binary]>=3.2,<4` there. Make the Java and Maven executables available in the SSH session’s PATH. Leave the guest benchmark port 15432 free.
3. Clone this benchmark branch into `~/kbr-benchmark` on the VM and check out the recorded probe commit. Clone Kbr separately into `~/kbr-broker-src`, fetch `pull/17/head`, and check out `886653d117501a6b0f095c9e5d967a17a2d6569f` there for the security fixture. On a trusted Linux x86-64 builder, check out that same SHA and run `cargo build --release --locked --bin kafka-broker`. In the build output directory run `sha256sum kafka-broker > SHA256SUMS`. Transfer the executable and its build-side manifest together to `~/kbr-bin/` on the VM.
4. In a mode-0600 `~/.kbr-region.env` on the VM, set shell-quoted `KBR_DB_USER`, `KBR_DB_NAME` and `KBR_DB_PASSWORD`. The Rust catalog at this commit uses a plaintext PostgreSQL connector. The runner starts stunnel on loopback, verifies the Azure PostgreSQL certificate chain and DNS hostname, and checks that PostgreSQL reports TLS on the resulting session. This relay is part of the measured topology. [Azure PostgreSQL TLS](https://learn.microsoft.com/en-us/azure/postgresql/security/security-tls-how-to-connect) · [stunnel certificate checks](https://www.stunnel.org/auth.html)

## Run and retain evidence

On the operator machine, sign the Azure CLI into the approved subscription. With Bash, jq and SSH available, set `SUBSCRIPTION`, `RG`, `VM`, `PG_SERVER`, `ACCOUNT`, `CONTAINER`, `IDENTITY` (user-assigned identity resource name), and `SSH_HOST` (SSH alias or user@host). Run the following from the benchmark checkout.

```bash
tests/interop/azure-region/run.sh evidence-centralus
```

The driver records the deployed SKUs, checks the three resource locations and both direct RBAC grants, and verifies the SSH destination’s VM ID using instance metadata. Immediately before each phase it reads back the account’s shared-key setting. Each guest process clears the account key and emulator setting. The two security runs execute the pinned PR #17 Java/librdkafka fixture on independent fresh topics. Each must acknowledge offset 0, survive SIGKILL, acknowledge offset 1, and fetch both original records. System mode clears the identity client ID. User mode selects the attached identity by client ID. A failed gate leaves a separate result and a nonzero driver exit.

The third phase uses the system identity and runs the following workload. The evidence folder on the operator machine contains resource metadata, one log per phase and separate statuses. Keep raw output and the recorded broker hash; review it before publishing. The logs include the selected user-assigned client ID.

```bash
~/kbr-venv/bin/python tests/interop/produce-batched.py \
  --broker ~/kbr-bin/kafka-broker --records 16384 --record-bytes 1024 --repeats 3
```

## Cleanup

After copying the evidence, verify that the selected group contains only this run’s resources. Delete the disposable group even if a gate fails. Wait for deletion and confirm `false`. Keep the resource-group name privately for a later billing check.

```bash
az resource list --subscription "$SUBSCRIPTION" --resource-group "$RG" -o table
az group delete --subscription "$SUBSCRIPTION" --name "$RG" --yes
az group exists --subscription "$SUBSCRIPTION" --name "$RG"
```
