# Two quick things only you can do (about 3 minutes)

I never type secrets, so these two pastes are yours. Everything else I'm driving in Chrome.

1. **Local `.env`**: in `Desktop/Configure/counterflow/`, copy `.env.example` to `.env` and paste the **SASL credential** (Kafka Portal → Connection Details → SASL Credentials, not the portal login) after `KAFKA_SASL_PASSWORD=`.
   ```bash
   cp ~/Desktop/Configure/counterflow/.env.example ~/Desktop/Configure/counterflow/.env && open -e ~/Desktop/Configure/counterflow/.env
   ```
2. **Chrome tab "Condense Core"**: the Deploy form for `cfengine` is open with the title `cf-detector`. Paste the same credential into **KAFKA_SASL_PASSWORD** and click **Deploy Application**.

Then send me "done". I'll create the topics, deploy `cf-threat` and the `cfingest` input app (that form will need the same paste), and run the end-to-end probe.

What's already true:
- `cfengine` v1.0.0 is published as a Condense Transform, built by Condense from our public repo.
- Condense v3 here has no HTTP Input connector or Split utility. Ingestion is our own Condense Input app, and routing happens inside cf-threat.
- The repo is public at https://github.com/Sahvendra7/counterflow. It has no secrets; I checked before flipping it.
