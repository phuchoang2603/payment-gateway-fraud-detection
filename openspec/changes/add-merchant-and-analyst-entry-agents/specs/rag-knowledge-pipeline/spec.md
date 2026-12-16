## ADDED Requirements

### Requirement: Knowledge audience fixed by the endpoint
The knowledge API SHALL serve its MCP tools at `/mcp` with every chunk visible and at `/merchant/mcp` with merchant and shared chunks only. At `/merchant/mcp`, `search_knowledge` SHALL return only `merchant` and `both` chunks and `get_knowledge_chunk` SHALL report an `analyst` chunk as not found. Neither tool SHALL take an audience from the model or from a header.

#### Scenario: Merchant endpoint asks for an analyst chunk
- **WHEN** a call at `/merchant/mcp` asks for an analyst-only chunk by id
- **THEN** the tool reports it as not found
