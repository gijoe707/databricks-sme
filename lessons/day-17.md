# Day 17: Azure security and networking

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 33–34, Python 33–34), 15 min speaking practice

## Outcomes

You can explain identity, secrets, encryption and every network path in an Azure Databricks deployment, and debug connection failures with a method.

## Why it matters

This is where data engineers with platform knowledge stand apart from data engineers who write queries. In banks, insurers and large enterprises, a project is often blocked for weeks by a private endpoint or a DNS zone, and the person who understands it becomes very valuable.

## Lesson

### Identity

| Identity | Used by | Notes |
|---|---|---|
| User | People | From Microsoft Entra ID with single sign-on and MFA |
| Group | Permissions | Define in Entra ID and sync at the **account** level |
| Service principal | Jobs, CI/CD, applications | Use for all production runs |
| Managed identity | Azure resources, access connectors | No secret to manage |

**Provisioning.** Databricks recommends automatic identity management, which reads users and groups from Entra ID as needed. SCIM provisioning at the account level is the alternative. Avoid workspace-level SCIM.

**Authentication for automation, best first:**

1. **Workload identity federation:** GitHub Actions or Azure DevOps presents its own short-lived token, and Databricks trusts it. No stored secret.
2. Managed identity, for tools that run on Azure.
3. OAuth client credentials for a service principal: a secret that must be rotated.
4. Personal access tokens: legacy. Limit their lifetime, or turn them off.

### Secrets

Never put passwords in notebooks, job parameters or cluster environment variables in plain text. The options:

- **Secrets in Unity Catalog:** a securable object `catalog.schema.secret`, with `READ SECRET` granted like any privilege. Check its release status in your region.
- **Secret scopes** backed by Databricks, or by **Azure Key Vault** (read-only from Databricks).

*Python · Not executed here*

```python
pwd = dbutils.secrets.get(scope="kv-prod", key="pg-password")
print(pwd)         # prints [REDACTED]
```

Redaction is not security. A person who can read the secret in code can print it one letter at a time. Control who has access, and prefer credentials without secrets.

### Encryption

| Data | Default | Option |
|---|---|---|
| ADLS | Microsoft-managed keys | Customer-managed key in Key Vault |
| Notebooks, queries, secrets in the control plane | Encrypted | Customer-managed key for **managed services** |
| VM disks | Encrypted | Customer-managed key for **managed disks** |
| Workspace storage | Encrypted | Customer-managed key for **DBFS root** |
| Unity Catalog managed data | Encrypted | Customer-managed key for **Unity Catalog** |
| In transit | TLS | Encryption between cluster nodes, optional |

Customer-managed keys need the Premium plan. Their real purpose is control: you can revoke access by disabling the key. Disabling it also stops your platform, so test key rotation and define who may do this.

### Network paths

There are four. Draw them, and most questions answer themselves.

```text
 (1) Users, BI, API  ----------------> Control plane          INBOUND
 (2) Classic compute ----------------> Control plane          CLASSIC (back-end)
 (3) Classic compute ----------------> Your data sources      your VNet
 (4) Serverless compute -------------> Your data sources      OUTBOUND (serverless)
```

**Path 1: inbound.** By default the workspace URL is public and protected by Entra ID. Options: IP access lists, Entra Conditional Access, or **inbound Private Link** with public access disabled.

**Path 2: classic compute to control plane.** With **secure cluster connectivity**, nodes have no public IP and open an outbound tunnel on 443. Traffic already stays on the Microsoft backbone. **Back-end Private Link** makes it use a private endpoint in your VNet.

**Path 3: classic compute to data.** Uses your VNet: service endpoints, private endpoints, peering, ExpressRoute or VPN.

**Path 4: serverless compute to data.** The compute is not in your VNet, so your VNet settings do not apply. This surprises people most often.

### VNet injection

VNet injection places classic compute in **your** VNet. You need two dedicated subnets: a **host** subnet and a **container** subnet, each `/26` or larger, in a VNet between `/16` and `/24`.

**Sizing.** Each node uses one IP in each subnet, and Azure reserves five per subnet.

*Python · Tested*

```python
def max_nodes(prefix):                       # one host-subnet IP per node, 5 reserved by Azure
    return 2 ** (32 - prefix) - 5
for p in (26, 25, 24, 23, 22):
    print(f"/{p} subnets -> about {max_nodes(p):4d} nodes in total across all running clusters")
```

**Output (from an actual run)**

```text
/26 subnets -> about   59 nodes in total across all running clusters
/25 subnets -> about  123 nodes in total across all running clusters
/24 subnets -> about  251 nodes in total across all running clusters
/23 subnets -> about  507 nodes in total across all running clusters
/22 subnets -> about 1019 nodes in total across all running clusters
```

Subnets are hard to change later, so size them for the peak of all concurrent clusters, not for one.

**Outbound access.** Clusters need egress for the control plane, package repositories and others. The documentation recommends an **Azure NAT gateway** for stable outbound IPs, and notes that new VNets after 31 March 2026 need an explicit outbound method. Many companies route egress through Azure Firewall with a user-defined route, and allow only the required destinations.

### Private Link types

| Type | Protects | Main pieces |
|---|---|---|
| Inbound (front-end) | Path 1 | `databricks_ui_api` endpoint in a transit VNet, and a `browser_authentication` endpoint for single sign-on |
| Classic (back-end) | Path 2 | `databricks_ui_api` endpoint in the workspace VNet |
| Outbound (serverless) | Path 4 | Private endpoints created from a network connectivity configuration |

All need the Premium plan. Inbound and classic also need VNet injection and secure cluster connectivity.

Two DNS details cause most failures:

- The workspace URL must resolve to the **private** IP inside your network, through the private DNS zone `privatelink.azuredatabricks.net`.
- Only **one** `browser_authentication` endpoint can exist per region and private DNS zone. If it lives in a workspace that someone deletes, login breaks for every workspace in the region. Host it in a dedicated, protected workspace that has no other use.

### Serverless networking

A **network connectivity configuration (NCC)** is an account-level, regional object that is attached to workspaces. From it you create **private endpoints** to your storage accounts, databases or a load balancer. The owner of the Azure resource must **approve** each one.

Without a private endpoint, serverless reaches Azure storage through service endpoints. To allow this through a storage firewall, add the storage account to an **Azure network security perimeter** and allow the service tag `AzureDatabricksServerless`.

> This changed recently. Allowlisting individual serverless **subnet IDs** on the storage firewall no longer works, according to the documentation, and causes `403 Forbidden`. Many blog posts and interviewers still describe the old method.

**Egress control.** Network policies limit which destinations serverless compute can reach, so that code cannot send data to an unknown host. For classic compute, use your firewall.

### Data exfiltration: the complete answer

"How do you stop someone copying data out?" needs several layers:

1. Unity Catalog least privilege, masks and no direct storage roles.
2. No public IPs; egress through a firewall with an allowlist (classic).
3. Serverless network policies.
4. Storage accounts closed to public networks, with shared keys disabled.
5. Limits on downloads and on personal compute.
6. Audit logs with alerts on unusual volume.

No single control is enough, and a person with legitimate access can still photograph a screen. Say so. Honest limits are a senior signal.

### Compliance features

The **compliance security profile** adds hardened images, monitoring and support for standards such as HIPAA and PCI-DSS. It limits some preview features. Turning it on is a decision for the security team.

## Learn by example

**Problem.** KiranaKart moves a job from classic to serverless compute. It fails with `403 Forbidden` on ADLS. The same code works on the old cluster. The storage account has "public access from selected networks", including the Databricks VNet subnets.

**Naive solution.** Set the storage account to "allow all networks".

**What goes wrong.** It works, and the storage account is now reachable from the internet. Security finds it in the next scan.

**Improved solution.** Serverless compute is not in the VNet, so its traffic does not come from the allowed subnets.

1. Confirm the source of the error. The message comes from Azure Storage, not Unity Catalog. Grants are therefore fine.
2. Choose between a **private endpoint through an NCC** (strict isolation, hourly cost) and a **network security perimeter** with the `AzureDatabricksServerless` service tag (simpler).
3. Create it in infrastructure code, start in learning mode if you use a perimeter, check the logs, then enforce.
4. Test from serverless and from classic, because the change affects both.

### A debugging method for connectivity

| Step | Check | Tool |
|---|---|---|
| 1 | Which compute, and which of the four paths? | Job definition |
| 2 | Does the name resolve, and to a private or public IP? | `nslookup host` in a notebook shell |
| 3 | Is the port reachable? | `nc -vz host port` |
| 4 | Who refuses: timeout, 403 or 401? | Error text |
| 5 | Route and rules | NSG, UDR, firewall logs |
| 6 | Private endpoint state | Approved or pending |

A **timeout** means the network drops packets. A **403** means that you reached the service and it refused you. A **401** means that authentication failed. This alone saves hours.

## Lab

1. In a classic cluster, run `nslookup <workspace>.azuredatabricks.net` and `nslookup <account>.dfs.core.windows.net`. Public or private?
2. Create a Key Vault-backed secret scope, read a secret and see the redaction.
3. On paper, draw the four paths for a bank: no public access, on-premises Oracle, serverless SQL warehouses and Power BI. Mark each private endpoint and DNS zone.
4. **Azure option:** deploy a workspace with VNet injection and two `/26` subnets. Start a cluster and look at the IPs in use. Delete everything the same day.
5. **Check:** you can say which side approves each private endpoint.

## Decision table

| Requirement | Solution |
|---|---|
| Fixed outbound IP for a partner's allowlist (classic) | NAT gateway or firewall |
| Reach on-premises databases from classic compute | VNet injection with ExpressRoute or VPN |
| Reach a private database from serverless | NCC private endpoint |
| Users only from the corporate network | Inbound Private Link, or IP access lists for a lighter version |
| CI/CD without secrets | Workload identity federation |
| Ability to revoke the provider's access to data | Customer-managed keys |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Serverless gets 403, classic works | Storage firewall allows only the VNet | Perimeter with service tag, or NCC private endpoint |
| Login loop after enabling Private Link | Missing `browser_authentication` endpoint or DNS | Create it in a dedicated workspace; check the zone |
| Cluster start fails: not enough IPs | Subnets too small | Larger subnets; plan ahead |
| Cluster start times out | Firewall blocks required destinations | Allow the documented service tags and hosts |
| Private endpoint has no effect | Pending approval, or DNS returns the public IP | Approve; link the DNS zone to the VNet |

## Check yourself

**1. (Recall) Name the two subnets for VNet injection.** Host (public) and container (private).

**2. (Recall) What is an NCC?** A network connectivity configuration: an account-level regional object that manages private endpoints for serverless compute.

**3. (Recall) What does secure cluster connectivity remove?** Public IPs on nodes and open inbound ports.

**4. (Applied) Largest cluster total for `/25` subnets?** About 123 nodes: 128 minus 5.

**5. (Applied) An error shows a timeout to port 1433. Which layer do you check?** Network: route, NSG, firewall, private endpoint. Not credentials.

**6. (Applied) Why is a managed identity better than a client secret?** There is nothing to store, leak or rotate.

**7. (Scenario) All workspaces lose browser login at the same time, but APIs work.** The regional `browser_authentication` endpoint or its DNS record was removed.

**8. (Scenario) Security demands that no data passes through the public internet. What do you tell them?** Traffic between classic compute and the control plane already uses the Microsoft backbone. Private Link adds private addressing, and blocks public access to the workspace and storage. List all four paths and state the control for each.

## Interview questions

**1. Design network security for a bank on Azure Databricks.**
*Strong answer:* "I go through the four paths. Users enter through inbound Private Link with public access disabled. Classic compute runs in an injected VNet with no public IPs, back-end Private Link, and egress through a firewall. Data sources use private endpoints, and on-premises uses ExpressRoute. Serverless uses an NCC with private endpoints, plus egress policies. Storage has public access and shared keys disabled. DNS is centralised. Then Unity Catalog and audit on top."
*Follow-up:* "What will break first?" DNS, and the browser authentication endpoint.
*Weak answer:* "I would use Private Link."

**2. What is the difference between VNet injection and Private Link?**
*Strong answer:* "VNet injection decides *where* classic compute runs: in my network. Private Link decides *how* connections travel: through private endpoints. I can use injection without Private Link. Neither changes serverless, which needs an NCC."
*Follow-up:* "Can you add VNet injection later?" Plan it at the start. Changing the network of an existing workspace has limitations, so check the current documentation.
*Weak answer:* "They are both for security."

**3. How do you manage secrets?**
*Strong answer:* "First I remove them: managed identities, service credentials and identity federation. What remains goes to Key Vault or Unity Catalog secrets, with access per job identity, rotation and audit. Redaction in notebooks is a convenience, not a control."
*Follow-up:* "A secret was committed to Git." Revoke and rotate it at once. Deleting the commit is not enough. Then check the audit logs for use.
*Weak answer:* "`dbutils.secrets`."

**4. Why does serverless make networking harder?**
*Strong answer:* "The compute is in Databricks' network, so my NSGs, routes and private endpoints do not apply. I need account-level configuration: an NCC for private access, network policies for egress, and a network security perimeter for storage. Those belong to different administrators, so it needs coordination."
*Follow-up:* "Does it reduce security?" It moves control to another place. Isolation is strong, but it must be configured on purpose.
*Weak answer:* "Serverless is not suitable for enterprises."

**5. How does CI/CD authenticate to production?**
*Strong answer:* "A service principal per environment, trusted through workload identity federation, so the pipeline exchanges its own token and stores no secret. Only the protected branch and environment can request it. The principal can deploy, but jobs run as a different principal with data access."
*Follow-up:* "Why two principals?" So that a compromised pipeline cannot read production data directly.
*Weak answer:* "A PAT stored as a pipeline variable."

## Recap

- Four paths: inbound, classic to control plane, classic to data, serverless to data.
- Injection is location; Private Link is route.
- Serverless ignores your VNet rules. Use an NCC, a perimeter and policies.
- Timeout is network, 403 is refused, 401 is authentication.
- The best secret is no secret.

**Sources:** [VNet injection](https://learn.microsoft.com/en-us/azure/databricks/security/network/classic/vnet-inject), [Private Link](https://learn.microsoft.com/en-us/azure/databricks/security/network/classic/private-link), [Secure cluster connectivity](https://learn.microsoft.com/en-us/azure/databricks/security/network/classic/secure-cluster-connectivity), [Serverless networking](https://learn.microsoft.com/en-us/azure/databricks/security/network/serverless-network-security/), [Serverless firewall configuration](https://learn.microsoft.com/en-us/azure/databricks/security/network/serverless-network-security/serverless-firewall-config), [Customer-managed keys](https://learn.microsoft.com/en-us/azure/databricks/security/keys/customer-managed-keys), [Unity Catalog secrets](https://learn.microsoft.com/en-us/azure/databricks/security/secrets/unity-catalog-secrets)
