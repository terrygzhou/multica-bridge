// Package tenant enforces the tenancy seal: a Paperclip agent credential
// is minted and used per (companyId, agentId, assignmentDigest) and never
// crosses companies (V2/V3, T011).
package tenant
