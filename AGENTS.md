# Repository instructions

## 子 Agent 使用規則

- 只有在使用者明確要求使用子 Agent 或平行處理時，才產生子 Agent。
- 簡單任務由主 Agent 直接完成。
- 不要讓子 Agent 再委派其他 Agent。
- 若需要委派，優先使用最符合任務而且成本較低的 Agent。

## Agent skills

### Issue tracker

Issues and PRDs live in this repository's GitHub Issues. See `docs/agents/issue-tracker.md`.

### Triage labels

Use the five canonical triage labels. See `docs/agents/triage-labels.md`.

### Domain docs

This is a single-context repository with a root `CONTEXT.md` and system-wide ADRs under `docs/adr/`. See `docs/agents/domain.md`.
