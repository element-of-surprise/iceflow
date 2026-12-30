// Review-only sizing fixture. No implementation may load or provision this format.
message WriterHistory {
  WriterRegistryEffect insertion = 1;
  AttemptTerminal new_status = 2;
  AttemptTerminal failure = 3;
  AttemptTerminal terminal = 4;
  WriterRegistryEffect removal = 5;
  WriterRegistryEffect clear = 6;
  WriterRegistryEffect recovery = 7;
  string insertion_version = 8;
  string new_version = 9;
  string failure_version = 10;
  string terminal_version = 11;
  string removal_version = 12;
  string clear_version = 13;
  string recovery_version = 14;
}

message WriterRegistryEffect {
  string operation_id = 1;
  string if_match = 2;
  string gate_lease_id = 3;
  bytes body = 4;
  bytes sha256 = 5;
  bool observed = 6;
}

// ScopePolicy is a trial declaration, not proof of provisioning or producer bounds.
message ScopePolicy {
  uint32 format_version = 1;
  string account = 2;
  string container = 3;
  string prefix = 4;
  string provision_id = 5;
  // Inclusive maximum encoded root length in bytes.
  uint32 root_bytes = 6;
  // Inclusive byte limits for conditions and observed or fenced versions, per target.
  uint32 registry_version_bytes = 7;
  uint32 status_version_bytes = 8;
  // Inclusive byte limits for replacement bodies. Price insertion by its stored
  // length, NEW by its ceiling, and each later effect by its own target's ceiling.
  uint32 insertion_bytes = 9;
  uint32 new_status_bytes = 10;
  uint32 later_status_bytes = 11;
  uint32 later_registry_bytes = 12;
}
