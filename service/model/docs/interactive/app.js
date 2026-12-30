/*
 * Interactive guide to iceflow/service/model.
 * Everything here is an educational illustration of documented behavior: it does not run the Go implementation,
 * is not a validator and makes no network requests. Dynamic text is rendered with textContent only.
 */
(function () {
  'use strict';

  const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)');
  const narrow = window.matchMedia('(max-width: 900px)');

  // ---------- DOM helpers ----------

  function el(tag, props, kids) {
    const node = document.createElement(tag);
    if (props) {
      for (const key of Object.keys(props)) {
        const v = props[key];
        if (v === undefined || v === null || v === false) continue;
        if (key === 'class') node.className = v;
        else if (key === 'text') node.textContent = v;
        else if (key === 'on') for (const ev of Object.keys(v)) node.addEventListener(ev, v[ev]);
        else node.setAttribute(key, v === true ? '' : String(v));
      }
    }
    return append(node, kids);
  }

  function append(node, kids) {
    if (kids === undefined || kids === null) return node;
    for (const k of Array.isArray(kids) ? kids : [kids]) {
      if (k === undefined || k === null || k === false) continue;
      node.appendChild(typeof k === 'string' ? document.createTextNode(k) : k);
    }
    return node;
  }

  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  // rich turns `backticked` spans into <code> elements; all other text stays plain text.
  function rich(text) {
    const frag = document.createDocumentFragment();
    String(text).split('`').forEach(function (part, i) {
      if (part) frag.appendChild(i % 2 ? el('code', { text: part }) : document.createTextNode(part));
    });
    return frag;
  }

  function plain(text) {
    return String(text).replace(/`/g, '');
  }

  function scrollBehavior() {
    return reduceMotion.matches ? 'auto' : 'smooth';
  }

  function reveal(target, focusNode) {
    target.scrollIntoView({ behavior: scrollBehavior(), block: 'start' });
    if (focusNode) focusNode.focus({ preventScroll: true });
  }

  // ---------- Data: type explorer ----------

  const GROUPS = [
    { id: 'ids', label: 'Identities' },
    { id: 'values', label: 'Values & grants' },
    { id: 'keys', label: 'Tuple keys' },
    { id: 'catalog', label: 'Catalog entries' },
    { id: 'frozen', label: 'Frozen boundaries' },
    { id: 'commands', label: 'Commands' },
    { id: 'outcomes', label: 'Results & outcomes' },
    { id: 'lifetime', label: 'Lifetime handles' },
    { id: 'attempt', label: 'Attempt-private' }
  ];

  const M = 'model.go';
  const C = 'command.go';

  // n name, g group, k kind, f file, l line, s summary, m members [name, type, note], w watch-outs, r related, ex example.
  const TYPES = [
    // Identities
    { n: 'TableID', g: 'ids', k: 'uuid.UUID', f: M, l: 27,
      s: 'A table\'s stable UUID. The zero TableID is the nil UUID and names no table.',
      m: [['underlying', 'uuid.UUID', '16 bytes; zero is the nil UUID'],
        ['ParseTableID', '(ctx, string) (TableID, error)', 'id.go:14; canonical lowercase non-nil text only'],
        ['String()', 'string', 'canonical lowercase text; "" for zero'], ['IsZero()', 'bool', 'nil UUID: no table'],
        ['Compare(TableID)', 'int', 'byte order, which is also canonical-text order']],
      w: ['A table created under a dropped table\'s name gets a new `TableID` and inherits none of its grants or constraints.',
        '`ParseTableID` accepts any UUID version but rejects the nil UUID and the uppercase, braced, URN and unhyphenated spellings that `uuid.Parse` alone accepts, as a permanent invalid argument.',
        '`String()` of the zero ID is "", not 36 zeros, so an absent ID stays an absent text field. Test absence with `IsZero()`.'],
      r: ['TableName', 'ImTable', 'ConstraintKey', 'SnapshotID'] },
    { n: 'SnapshotID', g: 'ids', k: 'uuid.UUID', f: M, l: 30,
      s: 'A catalog snapshot\'s UUID. The zero SnapshotID is the nil UUID and names no snapshot.',
      m: [['underlying', 'uuid.UUID', '16 bytes; zero is the nil UUID'],
        ['ParseSnapshotID', '(ctx, string) (SnapshotID, error)', 'id.go:29; as ParseTableID'],
        ['String()', 'string', 'canonical lowercase text; "" for zero'], ['IsZero()', 'bool', 'nil UUID: no snapshot'],
        ['Compare(SnapshotID)', 'int', 'byte order, which is also canonical-text order']],
      w: ['`Compare` sorts IDs; it is not chain order. A snapshot\'s chain position is `CatalogSnapshot.Sequence`; zero is genesis.',
        'Genesis has the zero `ParentID`, and its `String()` is "".'],
      r: ['CatalogSnapshot', 'CurrentPointer', 'Committed', 'Conflicted', 'ReadComplete'] },
    { n: 'TransactionID', g: 'ids', k: 'string', f: M, l: 35,
      s: 'The lowercase hex SHA-256 the catalog derives from its scope, the principal and the idempotency key.',
      m: [['underlying', 'string', '64 lowercase hex characters']],
      w: ['Not a UUID.', 'Retrying the same key as the same principal within the same catalog scope names the same transaction.',
        'Every SHA-256, including all zeros, names a transaction, so it stays a string: only the empty `TransactionID` means none.',
        'model never derives it: `catalog.Store.Identify` binds a frozen command to its identity.'],
      r: ['AttemptID', 'AttemptKey', 'FrozenCommand', 'Principal', 'Receipt'] },
    { n: 'AttemptID', g: 'ids', k: 'uint64', f: M, l: 38,
      s: 'Numbers a transaction\'s attempts, strictly increasing from 1.',
      m: [['underlying', 'uint64', '1, 2, 3 …; 0 means no attempt']],
      w: ['Zero means no attempt: a `Receipt` for a transaction without one, or a cursor `Registration`, carries 0.'],
      r: ['TransactionID', 'AttemptKey', 'PublicationTicket', 'Registration'] },
    { n: 'RegistrationID', g: 'ids', k: 'uuid.UUID', f: M, l: 42,
      s: 'The UUID of a lifetime registration in the catalog\'s registry. The zero RegistrationID is the nil UUID and names none.',
      m: [['underlying', 'uuid.UUID', '16 bytes; zero is the nil UUID'],
        ['ParseRegistrationID', '(ctx, string) (RegistrationID, error)', 'id.go:45; as ParseTableID'],
        ['String()', 'string', 'canonical lowercase text; "" for zero'], ['IsZero()', 'bool', 'nil UUID: no registration']],
      w: [], r: ['Registration'] },
    { n: 'GenerationID', g: 'ids', k: 'uuid.UUID', f: M, l: 45,
      s: 'A cluster generation\'s UUID. The zero GenerationID is the nil UUID and names no generation.',
      m: [['underlying', 'uuid.UUID', '16 bytes; zero is the nil UUID'],
        ['ParseGenerationID', '(ctx, string) (GenerationID, error)', 'id.go:58; as ParseTableID'],
        ['String()', 'string', 'canonical lowercase text; "" for zero'], ['IsZero()', 'bool', 'nil UUID: no generation']],
      w: ['A configured member\'s `Owner` is only a candidate, so it leaves `Generation` and `Epoch` zero.'],
      r: ['Owner', 'CatalogSnapshot', 'PublicationTicket', 'RecoverGeneration'] },
    { n: 'NodeID', g: 'ids', k: 'string', f: M, l: 49,
      s: 'A cluster node\'s nonempty configured name.',
      m: [['underlying', 'string', 'nonempty configured name']],
      w: ['Not a UUID and not a process identity: a replacement process may run under the same `NodeID` with a new incarnation.'],
      r: ['Owner', 'DrainMember', 'RemoveMember'] },
    { n: 'Digest', g: 'ids', k: '[32]byte', f: M, l: 53,
      s: 'A SHA-256 digest. Every value is a valid digest, including all zeros.',
      m: [['underlying', '[32]byte', 'SHA-256 bytes']],
      w: ['The zero `Digest` does not by itself mean that a digest is absent.',
        'Presence of a stored object is decided by `ObjectRef.Location`, not by its digest.'],
      r: ['ObjectRef', 'ObjectKey', 'IndexRef', 'PreparedProposal'] },

    // Values & grants
    { n: 'Principal', g: 'values', k: 'value struct', f: M, l: 57,
      s: 'An authenticated caller identity, compared exactly and ordered by (Provider, TenantID, SubjectID).',
      m: [['Provider', 'string', 'authentication provider, such as "entra"'],
        ['TenantID', 'string', 'for entra: canonical lowercase non-nil UUID'],
        ['SubjectID', 'string', 'for entra: canonical lowercase non-nil UUID'],
        ['Validate(ctx)', 'error', 'model.go:69; these rules, as a permanent invalid argument']],
      w: ['A valid Principal has nonempty, valid UTF-8 fields; the zero Principal names no one. The authentication router and the transport refuse any principal `Validate` rejects.',
        'It is an identity value: not a credential and not an authorization decision.'],
      r: ['Grant', 'NamespaceGrant', 'Request', 'FrozenCommand', 'Receipt'] },
    { n: 'Owner', g: 'values', k: 'value struct', f: M, l: 79,
      s: 'Identifies the process that owns a table\'s writes.',
      m: [['Node', 'NodeID', 'nonempty node ID'],
        ['Incarnation', 'string', 'UUID; new for a replacement process'],
        ['ReplicaID', 'uint64', 'nonzero Raft replica ID'],
        ['Endpoint', 'string', 'client endpoint for redirected writes'],
        ['Generation', 'GenerationID', 'cluster generation of the ownership'],
        ['Epoch', 'uint64', 'increments on owner or incarnation change; zero is valid']],
      w: ['A node ID or endpoint alone does not identify the owner: a write requires the catalog entry and the linearizable Raft assignment to match every field but `Endpoint`.'],
      r: ['NodeID', 'GenerationID', 'Table'] },
    { n: 'Grant', g: 'values', k: 'value struct', f: M, l: 98,
      s: 'One table ACL entry: a principal and the permission it holds on the table.',
      m: [['Principal', 'Principal', 'grantee'],
        ['Permission', 'pb.TablePermission', 'stored ACLs hold only READ, WRITE and READ_WRITE']],
      w: ['A table ACL holds at most one grant per principal.'],
      r: ['Table', 'ImTable', 'Principal', 'NamespaceGrant'] },
    { n: 'NamespaceGrant', g: 'values', k: 'value struct', f: M, l: 107,
      s: 'Delegates CREATE in one exact namespace to a principal.',
      m: [['Namespace', 'string', 'exact one-segment namespace; may have no tables yet'],
        ['Principal', 'Principal', 'grantee']],
      w: ['Grants no authority over existing tables or grants, and covers no other namespace.'],
      r: ['CatalogSnapshot', 'Grant'] },
    { n: 'ObjectRef', g: 'values', k: 'value struct', f: M, l: 116,
      s: 'References one immutable stored object by location and content digest.',
      m: [['Location', 'string', 'canonical az:// location'],
        ['Digest', 'Digest', 'SHA-256 of the object\'s exact bytes'],
        ['Size', 'int64', 'observed byte length; runtime enrichment']],
      w: ['The zero ObjectRef is absent. A reference with a `Location` is present even when its `Digest` is all zeros.',
        '`Size` may be 0 meaning unknown: encoding a catalog snapshot omits it and decoding leaves it zero.',
        'Whether a location lies within the catalog\'s scope and layout is the reader\'s check.'],
      r: ['Digest', 'ObjectKey', 'IndexRef', 'Registration'],
      ex: 'var ref model.ObjectRef       // zero: absent\nref.Location = "az://…/v1.json" // present, even if ref.Digest is all zeros\n_ = ref.Size                    // 0 may mean "unknown", not "empty"' },
    { n: 'IndexRef', g: 'values', k: 'value struct', f: M, l: 129,
      s: 'References the immutable index manifest of one of a table\'s key or foreign key constraints.',
      m: [['ConstraintID', 'string', 'PRIMARY KEY, UNIQUE or FOREIGN KEY constraint it serves'],
        ['Definition', 'Digest', 'semantic digest of the constraint definition'],
        ['CodecVersion', 'uint32', 'index key codec version'],
        ['Manifest', 'ObjectRef', 'the index manifest']],
      w: ['`Definition` and `CodecVersion` come from the manifest, so a decoded catalog snapshot leaves them zero until it is loaded.'],
      r: ['Table', 'StagedTable', 'Constraint'] },

    // Tuple keys
    { n: 'TableName', g: 'keys', k: 'generated tuple', f: 'tablename.go', l: 8,
      s: 'A comparable (namespace, name) pair, matched exactly; the key of `CatalogSnapshot.Tables`.',
      m: [['NewTableName', '(namespace, name string) TableName', 'constructor'],
        ['Namespace()', 'string', ''], ['Name()', 'string', ''],
        ['String()', 'string', 'display form "(sales, orders)"']],
      w: ['`String()` is for display, not a persisted encoding.'],
      r: ['Table', 'CatalogSnapshot', 'Overlay'],
      ex: 'n := model.NewTableName("sales", "orders")\nn.Namespace() // "sales"\nn.String()    // "(sales, orders)"' },
    { n: 'ObjectKey', g: 'keys', k: 'generated tuple', f: 'objectkey.go', l: 8,
      s: 'A comparable (location, digest) pair for keying immutable objects.',
      m: [['NewObjectKey', '(location string, digest Digest) ObjectKey', 'constructor'],
        ['Location()', 'string', ''], ['Digest()', 'Digest', '']],
      w: [], r: ['ObjectRef', 'Digest'] },
    { n: 'AttemptKey', g: 'keys', k: 'generated tuple', f: 'attemptkey.go', l: 8,
      s: 'A comparable (transaction, attempt) pair naming one attempt of one transaction.',
      m: [['NewAttemptKey', '(transaction TransactionID, attempt AttemptID) AttemptKey', 'constructor'],
        ['Transaction()', 'TransactionID', ''], ['Attempt()', 'AttemptID', '']],
      w: [], r: ['TransactionID', 'AttemptID', 'StagedTable'] },
    { n: 'ConstraintKey', g: 'keys', k: 'generated tuple', f: 'constraintkey.go', l: 8,
      s: 'A comparable (table UUID, constraint ID) pair.',
      m: [['NewConstraintKey', '(table TableID, constraint string) ConstraintKey', 'constructor'],
        ['Table()', 'TableID', ''], ['Constraint()', 'string', '']],
      w: [], r: ['Overlay', 'Constraint', 'TableID'] },
    // Catalog entries
    { n: 'Table', g: 'catalog', k: 'mutable builder', f: M, l: 148,
      s: 'The mutable construction form of one table\'s catalog entry; `Immutable()` converts it to an `ImTable`.',
      m: [['Name', 'TableName', 'matched exactly; its Tables key'], ['ID', 'TableID', 'unique within its snapshot'],
        ['Metadata', 'ObjectRef', 'current Iceberg metadata file'], ['Owner', 'Owner', 'current write owner'],
        ['Schema', 'Schema', 'hydrated from Iceberg metadata; zero until loaded'],
        ['ACL', '[]Grant', 'at most one per principal; empty denies all but cluster admins'],
        ['RestoreGrants', '[]Principal', 'RESTORE also requires WRITE; permits no reads'],
        ['ReferenceGrants', '[]Principal', 'may reference its keys from foreign keys'],
        ['Constraints', '[]Constraint', ''], ['Indexes', '[]IndexRef', ''],
        ['Immutable()', 'ImTable', 'copies its slices one level deep']],
      w: ['A builder, not published state. Writing to it after `Immutable()` never reaches the `ImTable`.',
        'A stored entry keeps its sets strictly increasing by principal or constraint ID, whatever their order here.'],
      r: ['ImTable', 'CatalogSnapshot', 'TableName', 'Grant'],
      ex: 't := model.Table{Name: model.NewTableName("sales", "orders"), ID: id}\nim := t.Immutable()          // copies ACL, grant, constraint and index slices\nt.ACL = append(t.ACL, grant) // im is unaffected' },
    { n: 'ImTable', g: 'catalog', k: 'generated immutable', f: 'Table_immutable.go', l: 14,
      s: 'The generated immutable form of `Table` that a catalog snapshot holds.',
      m: [['GetName()', 'TableName', 'Get… exists for every Table field'],
        ['GetACL()', 'immutable.Slice[Grant]', 'read-only view'],
        ['SetMetadata(v)', 'ImTable', 'returns a new value; the receiver is unchanged'],
        ['SetACL(v)', 'ImTable', 'Set… exists for every field'],
        ['Mutable()', 'Table', 'a copy you may edit']],
      w: ['`Set…` returns a new ImTable. It never changes the receiver.',
        'Copies are one level deep. Slice elements are copied as values, so values that hold pointers, such as frozen `Schema` and `Constraint` wrappers, share a frozen message that nothing mutates.'],
      r: ['Table', 'ImCatalogSnapshot', 'TableChange', 'Overlay'],
      ex: 'im2 := im.SetMetadata(v2) // im.GetMetadata() is still v1\nm := im.Mutable()          // an independent Table\nm.ACL[0].Permission = pb.TablePermission_TABLE_PERMISSION_READ_WRITE // im unchanged' },
    { n: 'CatalogSnapshot', g: 'catalog', k: 'mutable builder', f: M, l: 186,
      s: 'The mutable construction form of a catalog version; `Immutable()` converts it to an `ImCatalogSnapshot`.',
      m: [['Version', 'uint32', 'only 1 is supported'], ['ID / ParentID', 'SnapshotID', 'ParentID is zero for genesis'],
        ['Parent', 'ObjectRef', 'parent snapshot\'s record'], ['Sequence', 'uint64', 'chain position; 0 is genesis'],
        ['CommittedAt', 'time.Time', 'the zero time is a valid instant'],
        ['Transaction / Attempt', 'TransactionID / AttemptID', 'publisher'],
        ['RequestDigest / ProposalDigest', 'Digest', ''],
        ['Generation / GenerationProof', 'GenerationID / ObjectRef', ''],
        ['GenesisValidation', 'ObjectRef', 'genesis only'],
        ['CreateGrants', '[]NamespaceGrant', 'distinct'], ['Tables', 'map[TableName]ImTable', '']],
      w: ['Sequence 0 is the empty genesis snapshot: no parent, transaction, attempt, digests, create grants or tables, and it alone has a `GenesisValidation`.',
        'The fields a variant lacks are zero, yet the digests it has may still be all zeros.'],
      r: ['ImCatalogSnapshot', 'ImTable', 'CurrentPointer', 'NamespaceGrant'] },
    { n: 'ImCatalogSnapshot', g: 'catalog', k: 'generated immutable', f: 'CatalogSnapshot_immutable.go', l: 22,
      s: 'The generated immutable catalog version that catalog APIs publish and return.',
      m: [['GetTables()', 'immutable.Map[TableName, ImTable]', 'read-only map'],
        ['GetSequence()', 'uint64', 'Get… exists for every field'],
        ['SetTables(v)', 'ImCatalogSnapshot', 'returns a new value'],
        ['Mutable()', 'CatalogSnapshot', 'a copy you may edit']],
      w: ['It is a value, not a lease: a live `Registration` is what protects the objects a pinned snapshot references.'],
      r: ['CatalogSnapshot', 'ImTable', 'Overlay', 'Registration'] },
    { n: 'CurrentPointer', g: 'catalog', k: 'value struct', f: M, l: 225,
      s: 'A decoded current-pointer record naming the catalog\'s current snapshot.',
      m: [['Version', 'uint32', ''], ['SnapshotID', 'SnapshotID', ''],
        ['Snapshot', 'ObjectRef', 'digest of the record bytes; Size unset'], ['Sequence', 'uint64', ''],
        ['Transaction / Attempt', 'TransactionID / AttemptID', 'empty and zero for genesis'],
        ['RequestDigest / ProposalDigest', 'Digest', 'zero for genesis'], ['GenerationProof', 'ObjectRef', '']],
      w: ['Every repeated field must equal its snapshot\'s.', 'The pointer\'s ETag is not part of the record; the view that read it holds it.'],
      r: ['CatalogSnapshot', 'PreparedProposal', 'SnapshotID'] },

    // Frozen boundaries
    { n: 'Query', g: 'frozen', k: 'frozen wrapper', f: M, l: 249,
      s: 'A frozen query plan: a validated deep copy whose unspecified ordering defaults are filled in.',
      m: [['FreezeQuery', '(ctx, *pb.QueryPlan) (Query, error)', 'model.go:298'],
        ['Wire()', '*pb.QueryPlan', 'independent deep copy; nil for the zero Query']],
      w: ['Validation executes no query and grants no catalog authority.'],
      r: ['ResultSchema', 'Request', 'Batch'] },
    { n: 'Schema', g: 'frozen', k: 'frozen wrapper', f: M, l: 256,
      s: 'A frozen table schema whose field identities and types are validated.',
      m: [['FreezeSchema', '(ctx, *pb.Schema) (Schema, error)', 'model.go:307'],
        ['Wire()', '*pb.Schema', 'independent deep copy; nil for the zero Schema']],
      w: ['Field IDs are positive and unique across the whole schema; sibling names are nonempty and unique by exact bytes.',
        'A decoded catalog snapshot leaves `Table.Schema` zero until the Iceberg metadata is loaded.'],
      r: ['Table', 'StagedTable', 'ResultSchema'],
      ex: 's, err := model.FreezeSchema(ctx, wire) // validates and owns a deep copy\nc := s.Wire()                           // a fresh copy every call\nc.Fields[0].Name = "x"                  // s is unaffected' },
    { n: 'ResultSchema', g: 'frozen', k: 'frozen wrapper', f: M, l: 264,
      s: 'A frozen result schema whose column types are validated; its labels stay ordered and opaque.',
      m: [['FreezeResultSchema', '(ctx, *pb.ResultSchema) (ResultSchema, error)', 'model.go:316'],
        ['Wire()', '*pb.ResultSchema', 'independent deep copy']],
      w: ['Labels are not table field IDs. Ordered duplicate, case-distinct and empty labels are preserved.'],
      r: ['Batch', 'Query', 'Schema'] },
    { n: 'Constraint', g: 'frozen', k: 'frozen wrapper', f: M, l: 272,
      s: 'A frozen stored constraint definition, which carries its allocated UUID.',
      m: [['FreezeConstraint', '(ctx, *pb.Constraint) (Constraint, error)', 'model.go:325'],
        ['Wire()', '*pb.Constraint', 'independent deep copy']],
      w: ['`FreezeConstraint` validates a stored definition that already carries its allocated UUID; it allocates none.'],
      r: ['Table', 'IndexRef', 'ConstraintKey'] },
    { n: 'Batch', g: 'frozen', k: 'frozen wrapper', f: M, l: 280,
      s: 'A frozen batch of result rows whose widths and exact scalar types match its result schema.',
      m: [['FreezeBatch', '(ctx, *pb.Batch) (Batch, error)', 'model.go:334'],
        ['Wire()', '*pb.Batch', 'independent deep copy']],
      w: ['Freezing checks rows against the batch\'s own result schema; it does not run the query that produced them.', 'The zero Batch holds no rows.'],
      r: ['ResultSchema', 'Receipt'] },
    { n: 'Request', g: 'frozen', k: 'frozen wrapper', f: M, l: 289,
      s: 'A frozen ExecuteTransaction request bound to the authenticated principal that made it.',
      m: [['FreezeRequest', '(ctx, Principal, *pb.ExecuteTransactionRequest) (Request, error)', 'model.go:344'],
        ['Wire()', '*pb.ExecuteTransactionRequest', 'independent deep copy'],
        ['Principal()', 'Principal', 'bound when frozen']],
      w: ['Its deadline is the requested one. Freezing checks only that it is a valid timestamp; admission relates it to the clock.',
        'Allocates no identities. Each declared table set is sorted by exact namespace, then name, and may not repeat a table; read and write sets may overlap.',
        'The zero Request is not frozen, and `FreezeExecute` rejects it.'],
      r: ['FrozenCommand', 'Principal', 'Query', 'Batch'],
      ex: 'req, err := model.FreezeRequest(ctx, principal, wire)\n// wire stays the caller\'s; req owns a normalized deep copy\ncmd, err := model.FreezeExecute(ctx, req)' },

    // Commands
    { n: 'FrozenCommand', g: 'commands', k: 'frozen command', f: C, l: 198,
      s: 'One validated, normalized command bound to its principal, exact idempotency key and requested absolute deadline.',
      m: [['Principal()', 'Principal', ''], ['Key()', 'string', 'exact idempotency key'],
        ['Deadline()', 'time.Time', 'requested deadline, UTC'], ['Command()', 'Command', 'the union'],
        ['Valid()', 'bool', 'built by a Freeze function'], ['Kind()', 'string', 'request kind K'],
        ['Mode()', 'ExecutionMode', ''], ['Normalized()', 'proto.Message', 'new copy without the idempotency key']],
      w: ['`Deadline()` is the requested deadline. The catalog admits a deadline no later than it.',
        'The zero FrozenCommand is invalid: `Kind()` is "" and `Normalized()` is nil.',
        '`Normalized()` is the semantic projection that a request digest binds.'],
      r: ['Command', 'ExecutionMode', 'Request', 'InternalArgs', 'TransactionID'],
      ex: 'cmd, err := model.FreezeExecute(ctx, req)\ncmd.Kind()     // model.KindExecute\ncmd.Mode()     // ModeReadOnly only when the write set is empty\ncmd.Deadline() // requested, not admitted' },
    { n: 'Command', g: 'commands', k: 'generated union', f: 'command_union.go', l: 49,
      s: 'A closed union of the nine command payloads: Request, ReplaceGrants, AddMember, DrainMember, RemoveMember, ReassignOwners, RecoverGeneration, Compact and Expire.',
      m: [['Type()', 'CommandType', 'NotSet (0), Request (1) … Expire (9)'],
        ['SetCompact(v)', 'Compact', 'pointer receiver: replaces the member in place'],
        ['Compact()', 'Compact', 'zero value unless Type() is CommandTypeCompact']],
      w: ['Union `Set…` methods change the receiver, unlike `ImTable.Set…`, which returns a new value.',
        'Check `Type()` first: a mismatched accessor returns a zero value that looks like a held zero.'],
      r: ['FrozenCommand', 'InternalArgs', 'Request', 'Compact'],
      ex: 'var c model.Command   // Type() == model.CommandTypeNotSet\nc.SetCompact(cp)      // now CommandTypeCompact\n_ = c.Expire()        // zero Expire: c does not hold one' },
    { n: 'ExecutionMode', g: 'commands', k: 'uint8 enum', f: C, l: 25,
      s: 'Separates catalog publication from durable reads.',
      m: [['ModeUnknown', '0', 'zero value; no frozen command has it'],
        ['ModePublication', '1', 'may publish a catalog snapshot'],
        ['ModeReadOnly', '2', 'durable read: Execute with an empty declared write set']],
      w: ['Every command other than an Execute request with an empty write set is `ModePublication`, including administrative and internal commands.'],
      r: ['FrozenCommand', 'Receipt'] },
    { n: 'InternalArgs', g: 'commands', k: 'input struct', f: C, l: 278,
      s: 'An internal command and the identity it runs under: the input to `FreezeInternal`.',
      m: [['Principal', 'Principal', 'must be valid'], ['Key', 'string', 'exact nonempty idempotency key'],
        ['Deadline', 'time.Time', 'representable by a protobuf timestamp'],
        ['Command', 'Command', 'ReassignOwners, RecoverGeneration, Compact or Expire'],
        ['FreezeInternal', '(ctx, InternalArgs) (FrozenCommand, error)', 'command.go:290']],
      w: ['`FreezeInternal` rejects a `Command` that was not built by an internal constructor.'],
      r: ['FrozenCommand', 'Command', 'Compact', 'Expire'] },
    { n: 'ReplaceGrants', g: 'commands', k: 'frozen admin request', f: C, l: 52,
      s: 'A frozen, normalized administrative grant replacement.',
      m: [['FreezeReplaceGrants', '(ctx, Principal, *admin.ReplaceGrantsRequest) (FrozenCommand, error)', 'command.go:226'],
        ['Wire()', '*admin.ReplaceGrantsRequest', 'independent deep copy']],
      w: ['Its grant set\'s principals are sorted by (provider, tenant ID, subject ID) and contain no duplicate.'],
      r: ['FrozenCommand', 'Grant', 'Principal'] },
    { n: 'AddMember', g: 'commands', k: 'frozen admin request', f: C, l: 63,
      s: 'A frozen administrative request to add one voter.',
      m: [['FreezeAddMember', '(ctx, Principal, *admin.AddMemberRequest) (FrozenCommand, error)', 'command.go:239'],
        ['Wire()', '*admin.AddMemberRequest', 'independent deep copy']],
      w: ['The member\'s generation and state are server-owned and must be unset.'],
      r: ['DrainMember', 'RemoveMember', 'FrozenCommand'] },
    { n: 'DrainMember', g: 'commands', k: 'frozen admin request', f: C, l: 73,
      s: 'A frozen administrative request to drain one node.',
      m: [['FreezeDrainMember', '(ctx, Principal, *admin.DrainMemberRequest) (FrozenCommand, error)', 'command.go:252'],
        ['Wire()', '*admin.DrainMemberRequest', 'independent deep copy']],
      w: [], r: ['AddMember', 'RemoveMember', 'NodeID'] },
    { n: 'RemoveMember', g: 'commands', k: 'frozen admin request', f: C, l: 83,
      s: 'A frozen administrative request to remove one node.',
      m: [['FreezeRemoveMember', '(ctx, Principal, *admin.RemoveMemberRequest) (FrozenCommand, error)', 'command.go:265'],
        ['Wire()', '*admin.RemoveMemberRequest', 'independent deep copy']],
      w: [], r: ['AddMember', 'DrainMember', 'NodeID'] },
    { n: 'ReassignOwners', g: 'commands', k: 'internal command', f: C, l: 93,
      s: 'The internal command that assigns new owners to existing tables.',
      m: [['NewReassignOwners', '(ctx, []TableID) (ReassignOwners, error)', 'command.go:100'],
        ['Tables()', 'immutable.Slice[TableID]', 'sorted by bytes, which is also canonical-text order']],
      w: ['Needs a nonempty set of distinct non-nil table UUIDs.'],
      r: ['Owner', 'Command', 'InternalArgs'] },
    { n: 'RecoverGeneration', g: 'commands', k: 'internal command', f: C, l: 124,
      s: 'The internal command that activates the successor generation an authorization names.',
      m: [['NewRecoverGeneration', '(ctx, ObjectRef) (RecoverGeneration, error)', 'command.go:132'],
        ['Authorization()', 'ObjectRef', 'location and digest, without a Size']],
      w: ['Every SHA-256, including all zeros, is representable. The location\'s scope and layout are the catalog\'s check.'],
      r: ['GenerationID', 'ObjectRef', 'InternalArgs'] },
    { n: 'Compact', g: 'commands', k: 'internal command', f: C, l: 143,
      s: 'The internal command that rewrites one table\'s data without changing its logical contents.',
      m: [['NewCompact', '(ctx, TableID) (Compact, error)', 'command.go:149'], ['Table()', 'TableID', '']],
      w: [], r: ['Expire', 'InternalArgs', 'Command'] },
    { n: 'Expire', g: 'commands', k: 'internal command', f: C, l: 160,
      s: 'The internal command that expires one table\'s Iceberg snapshots, keeping the retained ones.',
      m: [['NewExpire', '(ctx, TableID, []int64) (Expire, error)', 'command.go:169'], ['Table()', 'TableID', ''],
        ['Retained()', 'immutable.Slice[int64]', 'ascending']],
      w: ['The retained Iceberg snapshot IDs must be nonempty and distinct; the constructor sorts them.'],
      r: ['Compact', 'InternalArgs', 'Command'] },
    // Results & outcomes
    { n: 'TransactionResult', g: 'outcomes', k: 'generated union', f: 'transactionresult_union.go', l: 39,
      s: 'A closed union of a transaction\'s outcome: Committed, Uncommitted, Conflicted or Indeterminate.',
      m: [['Type()', 'TransactionResultType', 'NotSet (0), Committed (1), Uncommitted (2), Conflicted (3), Indeterminate (4)'],
        ['Committed()', 'Committed', 'zero value unless Type() is Committed; likewise for the others'],
        ['SetCommitted(v)', 'Committed', 'pointer receiver: replaces the held member']],
      w: ['Switch on `Type()`. The zero union is `TransactionResultTypeNotSet`, which is not an outcome.'],
      r: ['Committed', 'Uncommitted', 'Conflicted', 'Indeterminate', 'PublicationComplete'],
      ex: 'switch r.Type() {\ncase model.TransactionResultTypeCommitted:\n\tc := r.Committed() // Snapshot, Sequence, Result\ncase model.TransactionResultTypeIndeterminate:\n\t// poll or look up; never repeat the work under another key\n}' },
    { n: 'Committed', g: 'outcomes', k: 'outcome', f: M, l: 365,
      s: 'The attempt\'s snapshot is on the authenticated catalog ancestry, or its retained commit evidence verifies.',
      m: [['Snapshot', 'SnapshotID', 'snapshot the transaction published'], ['Sequence', 'uint64', 'that snapshot\'s sequence'],
        ['Result', 'ObjectRef', 'result the committed proposal recorded']],
      w: [], r: ['TransactionResult', 'PublicationComplete', 'SnapshotID'] },
    { n: 'Uncommitted', g: 'outcomes', k: 'outcome', f: M, l: 377,
      s: 'Proven not to have committed, for a reason other than a competing publication. A new attempt may be authorized.',
      m: [['Reason', 'pb.ErrorKind', 'kind of the recorded failure']],
      w: ['Examples: admission failed, or the attempt was fenced before it published.'],
      r: ['TransactionResult', 'Conflicted'] },
    { n: 'Conflicted', g: 'outcomes', k: 'outcome', f: M, l: 384,
      s: 'Proven uncommitted, and another publication consumed its base. Retrying requires full execution on a fresh base.',
      m: [['Current', 'SnapshotID', 'current snapshot the fence found succeeding the base']],
      w: [], r: ['TransactionResult', 'Uncommitted', 'SnapshotID'] },
    { n: 'Indeterminate', g: 'outcomes', k: 'outcome', f: M, l: 391,
      s: 'Resolution has not decided the transaction. The caller may only poll or look it up.',
      m: [['Evidence', 'ObjectRef', 'proposal of the attempt\'s publication capability; zero when it has none']],
      w: ['Never repeat its work under another idempotency key: the original may still commit.'],
      r: ['TransactionResult', 'Receipt'] },
    { n: 'ExecutionResult', g: 'outcomes', k: 'generated union', f: 'executionresult_union.go', l: 37,
      s: 'A closed union of a transaction\'s execution state: Pending, ReadComplete or PublicationComplete.',
      m: [['Type()', 'ExecutionResultType', 'NotSet (0), Pending (1), ReadComplete (2), PublicationComplete (3)'],
        ['PublicationComplete()', 'PublicationComplete', 'zero value unless held']],
      w: ['It nests a `TransactionResult` only in `PublicationComplete`.'],
      r: ['Receipt', 'Pending', 'ReadComplete', 'PublicationComplete'] },
    { n: 'Pending', g: 'outcomes', k: 'execution state', f: M, l: 397,
      s: 'The transaction is not yet terminal. An execution state, not an outcome.',
      m: [['(no fields)', 'struct{}', '']], w: [], r: ['ExecutionResult', 'Receipt'] },
    { n: 'ReadComplete', g: 'outcomes', k: 'execution state', f: M, l: 400,
      s: 'A completed durable read.',
      m: [['Snapshot', 'SnapshotID', 'pinned base snapshot the read observed'], ['Result', 'ObjectRef', 'the read\'s stored result']],
      w: ['`Result.Size` may be 0 meaning unknown.'], r: ['ExecutionResult', 'Receipt', 'ObjectRef'] },
    { n: 'PublicationComplete', g: 'outcomes', k: 'execution state', f: M, l: 408,
      s: 'A publication transaction whose verified outcome is decided.',
      m: [['Outcome', 'TransactionResult', 'Committed, Uncommitted or Conflicted']],
      w: [], r: ['ExecutionResult', 'TransactionResult', 'Receipt'] },
    { n: 'Receipt', g: 'outcomes', k: 'value struct', f: M, l: 414,
      s: 'Reports a transaction\'s execution state.',
      m: [['Transaction', 'TransactionID', ''], ['Attempt', 'AttemptID', 'zero when the transaction has no attempt'],
        ['Principal', 'Principal', 'whose key names the transaction'],
        ['ReadTables', 'immutable.Slice[TableID]', 'completed durable read\'s effective read set'],
        ['State', 'ExecutionResult', ''], ['Results', 'immutable.Slice[Batch]', 'result batches returned with it'],
        ['Expired', 'bool', 'stored result certainly expired; an uncertain time is not expired']],
      w: ['A `Lookup` receipt carries no result rows and no read tables.'],
      r: ['ExecutionResult', 'TransactionID', 'Batch'] },

    // Lifetime handles
    { n: 'Registration', g: 'lifetime', k: 'handle', f: M, l: 447,
      s: 'This process\'s handle on one lifetime registration, whose durable record protects pinned roots while it remains live.',
      m: [['ID', 'RegistrationID', ''], ['Roots', 'immutable.Slice[ObjectRef]', 'protected root snapshots'],
        ['Deadline', 'time.Time', 'hard deadline; renewal never extends past it'],
        ['ExpiresAt', 'time.Time', 'conservative local expiry on this process\'s clock'],
        ['Incarnation', 'string', 'only that process may use it'],
        ['Transaction / Attempt', 'TransactionID / AttemptID', 'empty and zero for a cursor'],
        ['Dependencies', 'EffectiveSets', 'zero for a cursor'], ['Snapshot', 'SnapshotID', 'the snapshot it pinned'],
        ['RootManifest / Intent', 'ObjectRef', 'Intent only for a writer or durable read']],
      w: ['The handle alone does not prove liveness.',
        '`ExpiresAt` is not a server time; the holder must stop I/O and delivery before it, and `Renew` recomputes it.',
        '`Deadline` is no later than the transaction\'s admitted deadline, which is itself no later than the requested one.'],
      r: ['RegistrationID', 'EffectiveSets', 'PublicationTicket', 'ImCatalogSnapshot'] },
    { n: 'PublicationTicket', g: 'lifetime', k: 'handle', f: M, l: 477,
      s: 'This process\'s handle on its reservation of the exclusive publication lane for one attempt.',
      m: [['ID', 'string', 'ticket ID'], ['Transaction / Attempt', 'TransactionID / AttemptID', 'attempt allocated with the reservation'],
        ['Deadline', 'time.Time', 'no later than the admitted deadline'], ['Generation', 'GenerationID', ''],
        ['Holder', 'string', 'process incarnation'], ['ExpiresAt', 'time.Time', 'conservative local expiry'],
        ['Identity', 'ObjectRef', 'immutable identity record']],
      w: ['The holder renews it with `RenewReservation` and ends it with `ReleaseReservation`; model does neither.'],
      r: ['Registration', 'AttemptID', 'PreparedProposal'] },
    { n: 'EffectiveSets', g: 'lifetime', k: 'value struct', f: M, l: 434,
      s: 'The dependencies an attempt is admitted with, including those its integrity checks and cascades touch.',
      m: [['Reads', 'immutable.Slice[TableID]', 'includes integrity-only reads'],
        ['Writes', 'immutable.Slice[TableID]', 'includes every potential cascade target; empty for a durable read'],
        ['Definitions', 'immutable.Map[TableID, Digest]', 'constraint-set digest per effective table']],
      w: ['An empty constraint set still has its real digest.'],
      r: ['Registration', 'TableID', 'Digest'] },
    { n: 'PreparedProposal', g: 'lifetime', k: 'value struct', f: M, l: 501,
      s: 'A prepared writer attempt\'s publication proposal, which `Commit` installs.',
      m: [['Transaction / Attempt', 'TransactionID / AttemptID', ''], ['Request / Proposal', 'Digest', ''],
        ['Candidate / Inventory / Validation / Result', 'ObjectRef', 'uploaded evidence'],
        ['Pointer', 'CurrentPointer', 'pointer that publishing installs']],
      w: ['Preparing proves no commit; publication and resolution decide the outcome.'],
      r: ['CurrentPointer', 'PublicationTicket', 'TransactionResult'] },

    // Attempt-private
    { n: 'Overlay', g: 'attempt', k: 'attempt-private', f: M, l: 552,
      s: 'The read-your-writes state an attempt\'s ordered operations read and change, falling back to the pinned base.',
      m: [['Base', 'ImCatalogSnapshot', 'pinned base snapshot'], ['Tables', 'map[TableName]ImTable', 'current entries'],
        ['Staged', 'map[TableID]StagedTable', ''], ['Changes', 'map[TableName]TableChange', 'relative to Base'],
        ['Modes', 'map[ConstraintKey]pb.ConstraintMode', 'request-local constraint modes']],
      w: ['Published values inside it remain immutable; only the final overlay is published.',
        'Its users, such as transaction and query/compile, are still stubs: this is the planned shape, not a working SQL engine.'],
      r: ['ImCatalogSnapshot', 'StagedTable', 'TableChange', 'ConstraintKey'] },
    { n: 'StagedTable', g: 'attempt', k: 'attempt-private', f: M, l: 533,
      s: 'A table version that an attempt staged but has not published.',
      m: [['Table', 'TableID', ''], ['Schema', 'Schema', ''], ['Files', 'immutable.Slice[ObjectRef]', 'staged data files'],
        ['RowCount', 'int64', ''], ['Metadata', 'ObjectRef', 'staged Iceberg metadata'],
        ['Indexes', 'immutable.Slice[IndexRef]', ''], ['Attempt', 'AttemptKey', 'the attempt that staged it']],
      w: ['Staging is not publishing.'], r: ['Overlay', 'AttemptKey', 'Schema'] },
    { n: 'TableChange', g: 'attempt', k: 'attempt-private', f: M, l: 523,
      s: 'An attempt-private change to one table relative to the attempt\'s pinned base.',
      m: [['Before', 'TableID', 'zero for a table the attempt creates'], ['After', 'ImTable', 'entry once the change applies'],
        ['Dropped', 'bool', '']],
      w: [], r: ['Overlay', 'ImTable'] }
  ];

  const TYPE_BY_NAME = new Map(TYPES.map(function (t) { return [t.n, t]; }));

  // ---------- Data: packages ----------

  const STATUS = {
    impl: { sym: '●', text: 'implemented', badge: 'badge-impl' },
    stub: { sym: '◌', text: 'stub: blueprint, panics "not implemented"', badge: 'badge-stub' },
    model: { sym: '◆', text: 'this package', badge: 'badge-model' }
  };

  const LAYERS = [
    { name: 'Edge', note: 'RPC, identity and policy', pkgs: [
      { id: 'transport', st: 'stub', role: 'authenticates every RPC and adapts typed wire messages to the application',
        uses: ['Owner', 'Principal', 'Receipt', 'TableName'],
        extra: ['Implemented: its unary and stream interceptors authenticate the call\'s one `authorization` value through the `auth` router and bind the `model.Principal` to the handler\'s context; a call that proves none never reaches a handler.',
          '`Serve`, `StopAdmission` and `Close` are still stubs, as are its result conversions, so no server runs yet.'] },
      { id: 'auth', st: 'impl', role: 'routes credentials without fallback after a provider rejects them', uses: ['Principal'] },
      { id: 'auth/entra', st: 'impl', role: 'verifies configured Entra issuers and service-principal identities', uses: ['Principal'] },
      { id: 'authorize', st: 'impl', role: 'evaluates current policy, including compiler-derived cascade dependencies',
        uses: ['Command', 'Grant', 'ImCatalogSnapshot', 'ImTable', 'NamespaceGrant', 'Principal', 'Request', 'SnapshotID',
          'TableID', 'TableName'] }] },
    { name: 'Application', note: 'use cases', pkgs: [
      { id: 'service', path: 'service', st: 'stub',
        role: 'composes the application without owning transport or bypassing transaction admission',
        uses: ['Owner', 'Receipt', 'TableName'],
        extra: ['`New` builds the Entra provider, the `auth` router and the `authorize` access checker, then returns UnsupportedOperation: the catalog\'s signature, publisher, closure and control dispatch providers and its server clock bounds have no production implementation yet.',
          'Its application operations are still stubs, so the service cannot start or execute workloads.'] },
      { id: 'query', st: 'stub', role: 'owns pinned cursor lifetimes, bounded replay pages, and streaming cleanup',
        uses: ['Principal', 'Query'] },
      { id: 'mutation', st: 'stub', role: 'is the only application entry to typed atomic data mutations',
        uses: ['Receipt', 'Request'] },
      { id: 'maintenance', st: 'stub', role: 'owns bounded background maintenance and deletion-fenced physical GC',
        uses: ['Receipt', 'TableID'] }] },
    { name: 'Coordination & compute', note: 'attempts, integrity and execution', pkgs: [
      { id: 'transaction', st: 'stub', role: 'coordinates durable admission, serializable validation, and outcome resolution',
        uses: ['Batch', 'EffectiveSets', 'Overlay', 'PreparedProposal', 'PublicationTicket', 'Receipt', 'Registration',
          'Request', 'StagedTable', 'TableID', 'TransactionID', 'TransactionResult'] },
      { id: 'integrity', st: 'stub', role: 'plans dependencies and enforces constraints on every mutation path',
        uses: ['Digest', 'EffectiveSets', 'ImCatalogSnapshot', 'ObjectRef', 'Overlay', 'Registration', 'Request', 'TableID'] },
      { id: 'index', st: 'stub', role: 'accelerates integrity checks while preserving pinned full-scan semantics',
        uses: ['AttemptKey', 'Batch', 'Constraint', 'ImTable', 'IndexRef', 'Registration', 'StagedTable'] },
      { id: 'query/compile', st: 'stub', role: 'resolves exact logical identities before generating trusted SQL',
        uses: ['Constraint', 'Overlay', 'Query', 'Schema'] },
      { id: 'engine', st: 'stub', role: 'defines safe, disposable compute without catalog publication authority',
        uses: ['Batch', 'ObjectRef', 'ResultSchema', 'Schema', 'StagedTable', 'TableID', 'TableName'] },
      { id: 'tableio', st: 'stub', role: 'owns Iceberg metadata and file preparation, but never publishes the catalog',
        uses: ['AttemptID', 'ImTable', 'Registration', 'Schema', 'StagedTable', 'TransactionID'] },
      { id: 'cache', st: 'stub', role: 'provides bounded immutable-object caching, never authoritative storage',
        uses: ['ObjectKey', 'ObjectRef', 'Registration'] }] },
    { name: 'Storage, cluster & config', note: 'durable state and deployment', pkgs: [
      { id: 'catalog', st: 'impl', role: 'owns publication, durable outcome evidence, and lifetime fencing',
        uses: ['AttemptID', 'Batch', 'CatalogSnapshot', 'Command', 'Committed', 'Conflicted', 'Constraint', 'CurrentPointer',
          'Digest', 'EffectiveSets', 'ExecutionMode', 'ExecutionResult', 'FrozenCommand', 'GenerationID', 'Grant',
          'ImCatalogSnapshot', 'ImTable', 'Indeterminate', 'IndexRef', 'NamespaceGrant', 'NodeID', 'ObjectRef', 'Owner',
          'Pending', 'PreparedProposal', 'Principal', 'PublicationComplete', 'PublicationTicket', 'ReadComplete', 'Receipt',
          'RecoverGeneration', 'Registration', 'RegistrationID', 'SnapshotID', 'Table', 'TableID', 'TableName',
          'TransactionID', 'TransactionResult', 'Uncommitted'],
        extra: ['`Identify` → `catalog.Identity`, which holds the `TransactionID`',
          '`Reserve` / `RenewReservation` → `PublicationTicket`',
          '`Pin` → `Pinned{View, Registration}`; `Renew` → `Registration`',
          '`Prepare` → `PreparedProposal`; `Commit` → `TransactionResult`',
          '`CompleteRead` and `Lookup` → `Receipt`',
          '`ResolveTransaction` → `TransactionResult`; `At` → `ImCatalogSnapshot`'] },
      { id: 'cluster', st: 'stub', role: 'coordinates ephemeral Raft ownership and Blob-fenced generation recovery',
        uses: ['EffectiveSets', 'GenerationID', 'ObjectRef', 'Owner', 'Receipt', 'TableName'] },
      { id: 'blob', st: 'impl', role: 'provides Azure Blob storage with conditional writes and finite leases',
        uses: ['Digest', 'ObjectRef'] },
      { id: 'config', st: 'impl', role: 'validates deployment settings before required clients can be constructed',
        uses: ['NodeID', 'Owner', 'Principal'] }] },
    { name: 'Foundation', note: 'every package above imports model', foundation: true, pkgs: [
      { id: 'model', st: 'model', role: 'owns dependency-neutral identities and immutable boundary values', uses: [],
        extra: ['Imports only the wire protos (`proto`, `proto/admin`, `proto/command`, `proto/storage`), the `service/context` and `service/errors` utilities, gostdlib values, protobuf runtime and the Go standard library.',
          'Imports no domain package, so every domain package can depend on it without a cycle.',
          'Not shown: packages that do not reference model, such as `engine/duckdb`, `db/duckdbx` and `internal/blobname`.'] }] }
  ];

  const PKG_BY_ID = new Map();
  LAYERS.forEach(function (layer) { layer.pkgs.forEach(function (p) { PKG_BY_ID.set(p.id, p); }); });

  function usersOf(typeName) {
    const out = [];
    PKG_BY_ID.forEach(function (p) { if (p.uses.indexOf(typeName) >= 0) out.push(p.id); });
    return out;
  }

  // ---------- State ----------

  const state = {
    pkg: 'model', highlight: null,
    type: 'TransactionID', group: 'all', query: '',
    path: 'publish', step: 0, choice: {}
  };

  function inViewport(node) {
    const r = node.getBoundingClientRect();
    return r.top >= 48 && r.top < window.innerHeight - 48;
  }

  // focusIn moves focus to a heading, scrolling only when it is not already comfortably visible.
  function focusIn(container, heading, forceScroll) {
    if (forceScroll || narrow.matches || !inViewport(heading)) reveal(container, heading);
    else heading.focus({ preventScroll: true });
  }

  // ---------- Architecture map ----------

  const archMap = document.getElementById('arch-map');
  const archDetail = document.getElementById('arch-detail');
  const archStatus = document.getElementById('arch-status');
  const pkgButtons = new Map();

  function statusBadge(st) {
    const label = st === 'impl' ? 'Implemented' : st === 'stub' ? 'Blueprint' : 'This package';
    return el('span', { class: 'badge ' + STATUS[st].badge }, [
      el('span', { 'aria-hidden': 'true', text: STATUS[st].sym }), ' ' + label]);
  }

  function renderArchMap() {
    LAYERS.forEach(function (layer) {
      if (layer.foundation) {
        archMap.appendChild(el('div', { class: 'layer-arrow', 'aria-hidden': 'true', text: '↓ imports ↓' }));
      }
      const list = el('ul', { class: 'layer-pkgs' });
      layer.pkgs.forEach(function (p) {
        const mark = el('span', { class: 'uses-mark', hidden: true, text: '· uses' });
        const btn = el('button', {
          type: 'button', class: 'pkg', 'data-status': p.st, 'data-pkg': p.id, 'aria-pressed': 'false',
          on: { click: function () { selectPackage(p.id, narrow.matches); } }
        }, [el('span', { class: 'pkg-status', 'aria-hidden': 'true', text: STATUS[p.st].sym }), p.id,
          el('span', { class: 'visually-hidden', text: ', ' + STATUS[p.st].text }), mark]);
        pkgButtons.set(p.id, { btn: btn, mark: mark });
        list.appendChild(el('li', null, btn));
      });
      archMap.appendChild(el('div', { class: 'layer' + (layer.foundation ? ' layer-foundation' : '') }, [
        el('h3', null, [layer.name + ' ', el('span', { class: 'layer-note', text: layer.note })]), list]));
    });
  }

  function syncArchMap() {
    const users = state.highlight ? usersOf(state.highlight) : [];
    pkgButtons.forEach(function (v, id) {
      v.btn.setAttribute('aria-pressed', String(id === state.pkg));
      const marked = users.indexOf(id) >= 0;
      v.btn.classList.toggle('is-uses', marked);
      v.mark.hidden = !marked;
    });
  }

  function renderArchDetail() {
    const p = PKG_BY_ID.get(state.pkg);
    clear(archDetail);
    append(archDetail, [
      el('div', { class: 'detail-head' }, [el('h3', { id: 'arch-detail-title', tabindex: '-1', text: p.id }), statusBadge(p.st)]),
      el('p', { class: 'detail-path', text: 'iceflow/' + (p.path || 'service/' + p.id) }),
      el('p', { text: 'Package ' + p.id + ' ' + p.role + '.' })
    ]);
    if (p.st === 'stub') {
      archDetail.appendChild(el('p', { class: 'hint', text: 'Blueprint: its exported API is designed, but its remaining runtime bodies panic with "not implemented".' }));
    }
    if (p.uses.length) {
      append(archDetail, [
        el('p', { class: 'detail-label', text: 'Model types its non-test code references (' + p.uses.length + ')' }),
        el('ul', { class: 'type-chips' }, p.uses.map(function (n) {
          return el('li', null, el('button', { type: 'button', class: 'type-link', text: n,
            on: { click: function () { showType(n); } } }));
        }))
      ]);
    }
    if (p.extra) {
      append(archDetail, [
        el('p', { class: 'detail-label', text: p.id === 'model' ? 'Dependencies' : p.st === 'stub' ? 'Current state' : 'Where model values cross its API' }),
        el('ul', { class: 'plain-list' }, p.extra.map(function (x) { return el('li', null, rich(x)); }))
      ]);
    }
    if (state.highlight) {
      const users = usersOf(state.highlight);
      append(archDetail, [
        el('p', { class: 'detail-label', text: 'Map marks' }),
        el('p', null, [users.length + ' package' + (users.length === 1 ? '' : 's') + ' marked “uses” reference ',
          el('code', { text: state.highlight }), '.']),
        el('button', { type: 'button', class: 'btn btn-quiet', text: 'Clear marks', on: { click: clearMarks } })
      ]);
    }
  }

  function selectPackage(id, moveFocus) {
    state.pkg = id;
    syncArchMap();
    renderArchDetail();
    archStatus.textContent = 'Showing package ' + id + '.';
    if (moveFocus) focusIn(archDetail, document.getElementById('arch-detail-title'), true);
  }

  function showPackage(id) {
    selectPackage(id, false);
    reveal(archDetail, document.getElementById('arch-detail-title'));
  }

  function markUsers(name) {
    state.highlight = name;
    const users = usersOf(name);
    if (users.length && users.indexOf(state.pkg) < 0) state.pkg = users[0];
    syncArchMap();
    renderArchDetail();
    archStatus.textContent = users.length + ' packages marked as using ' + name + ': ' + users.join(', ') + '.';
    const first = users.length ? pkgButtons.get(users[0]).btn : document.getElementById('arch-detail-title');
    reveal(archMap, first);
  }

  function clearMarks() {
    state.highlight = null;
    syncArchMap();
    renderArchDetail();
    archStatus.textContent = 'Marks cleared.';
    pkgButtons.get(state.pkg).btn.focus();
  }

  // ---------- Type explorer ----------

  const search = document.getElementById('type-search');
  const searchClear = document.getElementById('type-clear');
  const filters = document.getElementById('type-filters');
  const typeCount = document.getElementById('type-count');
  const results = document.getElementById('type-results');
  const typeDetail = document.getElementById('type-detail');
  const chips = new Map();
  const items = new Map();

  const GROUP_LABEL = new Map(GROUPS.map(function (g) { return [g.id, g.label]; }));
  TYPES.forEach(function (t) {
    const parts = [t.n, t.k, t.s, GROUP_LABEL.get(t.g), t.f];
    t.m.forEach(function (m) { parts.push(m[0], m[1], m[2]); });
    t.w.forEach(function (w) { parts.push(w); });
    t.h = plain(parts.join(' ')).toLowerCase();
  });

  function tokens() {
    return state.query.toLowerCase().split(/\s+/).filter(Boolean);
  }

  function matching() {
    const toks = tokens();
    return TYPES.filter(function (t) { return toks.every(function (x) { return t.h.indexOf(x) >= 0; }); });
  }

  // highlight wraps every token occurrence in <mark> while keeping all text as text nodes.
  function highlight(text, toks) {
    const frag = document.createDocumentFragment();
    const lower = text.toLowerCase();
    const ranges = [];
    toks.forEach(function (x) {
      let i = lower.indexOf(x);
      while (i >= 0) { ranges.push([i, i + x.length]); i = lower.indexOf(x, i + x.length); }
    });
    ranges.sort(function (a, b) { return a[0] - b[0]; });
    let at = 0;
    ranges.forEach(function (r) {
      if (r[1] <= at) return;
      const start = Math.max(r[0], at);
      if (start > at) frag.appendChild(document.createTextNode(text.slice(at, start)));
      frag.appendChild(el('mark', { text: text.slice(start, r[1]) }));
      at = r[1];
    });
    if (at < text.length) frag.appendChild(document.createTextNode(text.slice(at)));
    return frag;
  }

  function renderFilters() {
    [{ id: 'all', label: 'All' }].concat(GROUPS).forEach(function (g) {
      const count = el('span', { class: 'count' });
      const chip = el('button', { type: 'button', class: 'chip', 'aria-pressed': String(g.id === state.group),
        on: { click: function () { setGroup(g.id); } } }, [g.label + ' ', count]);
      chips.set(g.id, { chip: chip, count: count });
      filters.appendChild(chip);
    });
  }

  function setGroup(id) {
    state.group = id;
    chips.forEach(function (v, key) { v.chip.setAttribute('aria-pressed', String(key === id)); });
    renderResults();
  }

  function renderResults() {
    const toks = tokens();
    const hits = matching();
    chips.get('all').count.textContent = String(hits.length);
    GROUPS.forEach(function (g) {
      chips.get(g.id).count.textContent = String(hits.filter(function (t) { return t.g === g.id; }).length);
    });
    const shown = state.group === 'all' ? hits : hits.filter(function (t) { return t.g === state.group; });
    clear(results);
    items.clear();
    if (!shown.length) {
      results.appendChild(el('p', { class: 'empty' }, state.query
        ? ['No type matches ', el('q', { text: state.query }), state.group === 'all' ? '.' : ' in ' + GROUP_LABEL.get(state.group) + '.']
        : 'No types in this domain.'));
    }
    GROUPS.forEach(function (g) {
      const inGroup = shown.filter(function (t) { return t.g === g.id; });
      if (!inGroup.length) return;
      const list = el('ul', { class: 'result-list' });
      inGroup.forEach(function (t) {
        const btn = el('button', { type: 'button', class: 'type-item', 'data-type': t.n,
          on: { click: function () { selectType(t.n, 'item'); }, keydown: onItemKey } }, [
          el('span', { class: 'type-item-top' }, [el('span', { class: 'type-item-name' }, highlight(t.n, toks)),
            el('span', { class: 'type-item-kind', text: t.k })]),
          el('span', { class: 'type-item-sum' }, highlight(plain(t.s), toks))]);
        if (t.n === state.type) btn.setAttribute('aria-current', 'true');
        items.set(t.n, btn);
        list.appendChild(el('li', null, btn));
      });
      results.appendChild(el('div', { class: 'result-group' }, [el('h3', { text: g.label }), list]));
    });
    let msg = shown.length + ' of ' + TYPES.length + ' types';
    if (state.query) msg += ' match “' + state.query + '”';
    if (state.group !== 'all') msg += ' in ' + GROUP_LABEL.get(state.group);
    typeCount.textContent = msg + '.';
  }

  function onItemKey(ev) {
    const all = Array.prototype.slice.call(results.querySelectorAll('.type-item'));
    const i = all.indexOf(ev.currentTarget);
    let next = -1;
    if (ev.key === 'ArrowDown') next = Math.min(i + 1, all.length - 1);
    else if (ev.key === 'ArrowUp') next = Math.max(i - 1, 0);
    else if (ev.key === 'Home') next = 0;
    else if (ev.key === 'End') next = all.length - 1;
    if (next < 0) return;
    ev.preventDefault();
    all[next].focus();
  }

  function selectType(name, how) {
    const t = TYPE_BY_NAME.get(name);
    if (!t) return;
    state.type = name;
    if (!items.has(name)) {
      state.query = '';
      search.value = '';
      setGroup('all');
    }
    items.forEach(function (btn, key) {
      if (key === name) btn.setAttribute('aria-current', 'true');
      else btn.removeAttribute('aria-current');
    });
    renderTypeDetail();
    if (how) focusIn(typeDetail, document.getElementById('type-detail-title'), how === 'jump');
  }

  function showType(name) {
    selectType(name, 'jump');
  }

  function renderTypeDetail() {
    const t = TYPE_BY_NAME.get(state.type);
    const users = usersOf(t.n);
    clear(typeDetail);
    append(typeDetail, [
      el('div', { class: 'detail-head' }, [el('h3', { id: 'type-detail-title', tabindex: '-1', text: t.n }),
        el('span', { class: 'badge badge-kind', text: t.k })]),
      el('p', { class: 'detail-path' }, [GROUP_LABEL.get(t.g) + ' · ',
        el('a', { class: 'source-link', href: '../../' + t.f }, [
          el('span', { class: 'visually-hidden', text: 'Open source file ' }), t.f + ':' + t.l])]),
      el('p', { class: 'detail-summary' }, rich(t.s)),
      el('table', { class: 'members' }, [
        el('caption', { class: 'visually-hidden', text: 'Representative members of ' + t.n }),
        el('thead', null, el('tr', null, [el('th', { scope: 'col', text: 'Member' }), el('th', { scope: 'col', text: 'Type' }),
          el('th', { scope: 'col', text: 'Note' })])),
        el('tbody', null, t.m.map(function (m) {
          return el('tr', null, [el('td', { text: m[0] }), el('td', { text: m[1] }), el('td', { text: m[2] || '—' })]);
        }))])
    ]);
    if (t.w.length) {
      append(typeDetail, [el('p', { class: 'detail-label', text: 'Watch out' }),
        el('ul', { class: 'watch' }, t.w.map(function (w) { return el('li', null, el('span', null, rich(w))); }))]);
    }
    if (t.ex) {
      append(typeDetail, [el('p', { class: 'detail-label', text: 'Sketch' }),
        el('pre', { class: 'step-code' }, el('code', { text: t.ex }))]);
    }
    append(typeDetail, [el('p', { class: 'detail-label', text: 'Related types' }),
      el('ul', { class: 'type-chips' }, t.r.map(function (r) {
        return el('li', null, el('button', { type: 'button', class: 'type-link', text: r,
          on: { click: function () { selectType(r, 'jump'); } } }));
      }))]);
    archDetailUsers(t, users);
    const actions = el('div', { class: 'detail-actions' }, [
      el('button', { type: 'button', class: 'btn btn-quiet', text: 'Back to results', on: { click: backToResults } })]);
    if (users.length) {
      actions.appendChild(el('button', { type: 'button', class: 'btn', text: 'Mark users in the map',
        on: { click: function () { markUsers(t.n); } } }));
    }
    typeDetail.appendChild(actions);
  }

  function archDetailUsers(t, users) {
    typeDetail.appendChild(el('p', { class: 'detail-label', text: 'Referenced by (non-test code)' }));
    if (!users.length) {
      typeDetail.appendChild(el('p', { class: 'hint', text: 'No package outside model references it directly yet.' }));
      return;
    }
    typeDetail.appendChild(el('ul', { class: 'type-chips' }, users.map(function (id) {
      return el('li', null, el('button', { type: 'button', class: 'type-link pkg-link', text: id,
        'aria-label': 'Package ' + id, on: { click: function () { showPackage(id); } } }));
    })));
  }

  function backToResults() {
    const btn = items.get(state.type);
    if (btn) reveal(btn, btn);
    else reveal(search, search);
  }

  function onSearch() {
    state.query = search.value.trim().slice(0, 80);
    renderResults();
  }

  // ---------- Freezing demo (illustration only) ----------

  const freezeStatus = document.getElementById('freeze-status');
  const freezeLog = document.getElementById('freeze-log');
  const tableStage = document.getElementById('table-stage');
  const schemaStage = document.getElementById('schema-stage');
  const tableName = document.getElementById('demo-table-name');
  const fieldName = document.getElementById('demo-field-name');
  const fieldId = document.getElementById('demo-field-id');
  freezeLog.tabIndex = 0;

  function say(msg) {
    freezeStatus.textContent = msg;
    freezeLog.appendChild(el('li', { text: msg }));
    while (freezeLog.children.length > 30) freezeLog.removeChild(freezeLog.firstChild);
    freezeLog.scrollTop = freezeLog.scrollHeight;
  }

  function card(title, role, rows, opts) {
    const o = opts || {};
    const c = el('div', { class: 'val-card' + (o.absent ? ' is-absent' : '') + (o.error ? ' is-error' : '') }, [
      el('h4', { text: title }), el('p', { class: 'val-role', text: role })]);
    if (rows.length) {
      c.appendChild(el('dl', { class: 'val-rows' }, rows.map(function (r) {
        const flag = r.mark === 'changed' ? el('span', { class: 'flag flag-changed', text: 'changed' })
          : r.mark === 'kept' ? el('span', { class: 'flag flag-kept', text: 'unchanged' }) : null;
        return el('div', { class: 'val-row' + (r.mark ? ' ' + r.mark : '') }, [
          el('dt', null, [el('span', { text: r.label }), flag]), el('dd', { text: r.value })]);
      })));
    }
    if (o.error) c.appendChild(el('p', { class: 'val-error', text: o.error }));
    if (o.note) c.appendChild(el('p', { class: 'val-note' }, rich(o.note)));
    return c;
  }

  function acl(list) {
    return '[' + list.map(function (g) { return '{' + g.p + ' ' + g.perm + '}'; }).join(' ') + ']';
  }

  function copyACL(list) {
    return list.map(function (g) { return { p: g.p, perm: g.perm }; });
  }

  // Table → ImTable

  function tableDefaults() {
    return { t: { name: 'orders', acl: [{ p: 'alice', perm: 'READ' }], meta: 'v1.metadata.json' },
      im: null, im2: null, m: null, marks: {} };
  }
  let tbl = tableDefaults();

  function renderTable() {
    const k = tbl.marks;
    const t = tbl.t;
    clear(tableStage);
    tableStage.appendChild(card('t', 'Table · mutable builder', [
      { label: 't.Name.String()', value: '(sales, ' + t.name + ')', mark: k.tName },
      { label: 't.ACL', value: acl(t.acl), mark: k.tACL },
      { label: 't.Metadata', value: t.meta }]));
    if (tbl.im) {
      tableStage.appendChild(card('im', 'ImTable · generated immutable form', [
        { label: 'im.GetName().String()', value: '(sales, ' + tbl.im.name + ')', mark: k.imName },
        { label: 'im.GetACL()', value: acl(tbl.im.acl), mark: k.imACL },
        { label: 'im.GetMetadata()', value: tbl.im.meta, mark: k.imMeta }]));
    } else {
      tableStage.appendChild(card('im', 'ImTable · not created yet', [],
        { absent: true, note: 'Press `im := t.Immutable()` to freeze the builder.' }));
    }
    const derived = [];
    if (tbl.im2) derived.push({ label: 'im2.GetMetadata()', value: tbl.im2.meta, mark: k.im2 });
    if (tbl.m) derived.push({ label: 'm.ACL', value: acl(tbl.m.acl), mark: k.m });
    tableStage.appendChild(card('im2, m', 'Values derived from im', derived, derived.length ? null
      : { absent: true, note: '`SetMetadata` and `Mutable()` create these from `im`.' }));
    document.querySelectorAll('[data-needs-frozen]').forEach(function (b) { b.disabled = !tbl.im; });
  }

  const tableActions = {
    freeze: function () {
      const again = !!tbl.im;
      tbl.im = { name: tbl.t.name, acl: copyACL(tbl.t.acl), meta: tbl.t.meta };
      tbl.im2 = null;
      tbl.m = null;
      tbl.marks = { imName: 'changed', imACL: 'changed', imMeta: 'changed' };
      return (again ? 'im now holds a fresh copy of t (im2 and m cleared). ' : '')
        + 'Immutable() copied the ACL slice one level deep. Grant is a value struct, so im shares no element with t.';
    },
    mutate: function () {
      const g = tbl.t.acl[0];
      if (g.perm === 'WRITE') { tbl.marks = {}; return 't.ACL[0] already holds WRITE; nothing changed.'; }
      g.perm = 'WRITE';
      tbl.marks = { tACL: 'changed', imACL: tbl.im ? 'kept' : undefined };
      return tbl.im ? 'Changed the builder\'s own ACL element. im.GetACL() still reads READ: it holds its own copy.'
        : 'Changed the builder. Nothing is frozen yet, so only t exists.';
    },
    append: function () {
      if (tbl.t.acl.some(function (g) { return g.p === 'bob'; })) {
        tbl.marks = {};
        return 't.ACL already has a grant for bob: an ACL holds at most one grant per principal.';
      }
      tbl.t.acl.push({ p: 'bob', perm: 'READ' });
      tbl.marks = { tACL: 'changed', imACL: tbl.im ? 'kept' : undefined };
      return tbl.im ? 'Appended to the builder\'s slice. im.GetACL() still has one grant.' : 'Appended to the builder\'s slice.';
    },
    set: function () {
      tbl.im2 = { meta: 'v2.metadata.json' };
      tbl.marks = { im2: 'changed', imMeta: 'kept' };
      return 'SetMetadata returned a new ImTable, im2. im.GetMetadata() is still v1.metadata.json.';
    },
    mutable: function () {
      tbl.m = { acl: copyACL(tbl.im.acl) };
      tbl.m.acl[0].perm = 'READ_WRITE';
      tbl.marks = { m: 'changed', imACL: 'kept' };
      return 'Mutable() returned an independent Table. Editing m.ACL[0] left im.GetACL() unchanged.';
    },
    reset: function () {
      tbl = tableDefaults();
      tableName.value = 'orders';
      clear(freezeLog);
      return 'Table scenario reset.';
    }
  };

  let nameTimer = 0;
  tableName.addEventListener('input', function () {
    tbl.t.name = tableName.value;
    tbl.marks = { tName: 'changed', imName: tbl.im ? 'kept' : undefined };
    renderTable();
    clearTimeout(nameTimer);
    nameTimer = setTimeout(function () {
      say('Edited t.Name to (sales, ' + tbl.t.name + ').' + (tbl.im ? ' im.GetName() keeps its frozen copy.' : ''));
    }, 600);
  });

  // pb.Schema → Schema.Wire()

  function schemaDefaults() {
    return { s: null, err: '', c: undefined, marks: {} };
  }
  let sch = schemaDefaults();

  function wireFields() {
    return [{ id: '1', name: 'order_id' }, { id: fieldId.value.trim(), name: fieldName.value }];
  }

  function fieldsText(fields) {
    return '[' + fields.map(function (f) { return '{Id:' + (f.id === '' ? '?' : f.id) + ' Name:' + JSON.stringify(f.name) + '}'; }).join(' ') + ']';
  }

  // freezeSchema checks only the two documented field rules, in FreezeSchema's per-field order.
  function freezeSchema(fields) {
    const ids = {};
    const names = {};
    for (const f of fields) {
      if (!/^-?\d+$/.test(f.id)) return { demo: true, err: 'Enter an integer Id: a wire field ID is an int32.' };
      const id = Number(f.id);
      if (id <= 0 || ids[id]) return { err: 'field ID ' + id + ' is not positive and unique' };
      ids[id] = true;
      if (f.name === '' || Object.prototype.hasOwnProperty.call(names, f.name)) {
        return { err: 'field ' + id + ' needs a nonempty name unique among its exact siblings' };
      }
      names[f.name] = true;
    }
    return { fields: fields.map(function (f) { return { id: f.id, name: f.name }; }) };
  }

  function renderSchema() {
    const k = sch.marks;
    clear(schemaStage);
    schemaStage.appendChild(card('wire', '*pb.Schema · caller-owned input', [
      { label: 'wire.Fields', value: fieldsText(wireFields()), mark: k.wire }]));
    if (sch.s) {
      schemaStage.appendChild(card('s', 'Schema · frozen', [
        { label: 's (owned copy)', value: fieldsText(sch.s), mark: k.s }]));
    } else {
      schemaStage.appendChild(card('s', 'Schema · zero value', [{ label: 's.Wire()', value: 'nil', mark: k.s }],
        sch.err ? { error: 'err: ' + sch.err, note: 'A rejected freeze returns the zero `Schema`.' }
          : { absent: true, note: 'Nothing frozen yet.' }));
    }
    if (sch.c === undefined) {
      schemaStage.appendChild(card('c', '*pb.Schema · not requested yet', [], { absent: true, note: 'Press `c := s.Wire()`.' }));
    } else {
      schemaStage.appendChild(card('c', '*pb.Schema · returned copy',
        [{ label: 'c' + (sch.c ? '.Fields' : ''), value: sch.c ? fieldsText(sch.c) : 'nil', mark: k.c }]));
    }
    document.querySelectorAll('[data-needs-copy]').forEach(function (b) { b.disabled = !sch.c; });
  }

  const schemaActions = {
    freeze: function () {
      const r = freezeSchema(wireFields());
      if (r.demo) {
        sch.marks = {};
        return r.err + ' Nothing was frozen.';
      }
      if (r.err) {
        sch.s = null;
        sch.err = r.err;
        sch.marks = { s: 'changed' };
        return 'FreezeSchema rejected its own copy: ' + r.err + '. s is the zero Schema.';
      }
      sch.s = r.fields;
      sch.err = '';
      sch.marks = { s: 'changed' };
      return 'FreezeSchema validated and kept its own deep copy. Editing the inputs now changes only wire.';
    },
    wire: function () {
      sch.c = sch.s ? sch.s.map(function (f) { return { id: f.id, name: f.name }; }) : null;
      sch.marks = { c: 'changed', s: sch.s ? 'kept' : undefined };
      return sch.s ? 's.Wire() returned a fresh deep copy, c.' : 's is the zero Schema, so s.Wire() returned nil.';
    },
    'mutate-copy': function () {
      sch.c[0].name = 'x';
      sch.marks = { c: 'changed', s: sch.s ? 'kept' : undefined, wire: 'kept' };
      return 'Changed the copy c only. s and wire are unaffected; another s.Wire() would return the original names.';
    },
    reset: function () {
      sch = schemaDefaults();
      fieldName.value = 'total';
      fieldId.value = '2';
      clear(freezeLog);
      return 'Schema scenario reset.';
    }
  };

  let fieldTimer = 0;
  function onFieldInput() {
    sch.marks = { wire: 'changed', s: sch.s ? 'kept' : undefined, c: sch.c ? 'kept' : undefined };
    renderSchema();
    clearTimeout(fieldTimer);
    fieldTimer = setTimeout(function () {
      say('Edited the caller\'s wire.Fields[1].' + (sch.s ? ' The frozen s keeps its own copy.' : ''));
    }, 600);
  }
  fieldName.addEventListener('input', onFieldInput);
  fieldId.addEventListener('input', onFieldInput);

  function bindActions(attr, actions, render) {
    document.querySelectorAll('[' + attr + ']').forEach(function (btn) {
      btn.addEventListener('click', function () {
        const fn = actions[btn.getAttribute(attr)];
        if (!fn || btn.disabled) return;
        clearTimeout(nameTimer);
        clearTimeout(fieldTimer);
        const msg = fn();
        render();
        say(msg);
      });
    });
  }

  // Tabs

  const tabs = [document.getElementById('freeze-tab-table'), document.getElementById('freeze-tab-schema')];

  function selectTab(tab, focus) {
    tabs.forEach(function (t) {
      const on = t === tab;
      t.setAttribute('aria-selected', String(on));
      t.tabIndex = on ? 0 : -1;
      document.getElementById(t.getAttribute('aria-controls')).hidden = !on;
    });
    if (focus) tab.focus();
  }

  tabs.forEach(function (tab, i) {
    tab.addEventListener('click', function () { selectTab(tab, false); });
    tab.addEventListener('keydown', function (ev) {
      let j = -1;
      if (ev.key === 'ArrowRight') j = (i + 1) % tabs.length;
      else if (ev.key === 'ArrowLeft') j = (i - 1 + tabs.length) % tabs.length;
      else if (ev.key === 'Home') j = 0;
      else if (ev.key === 'End') j = tabs.length - 1;
      if (j < 0) return;
      ev.preventDefault();
      selectTab(tabs[j], true);
    });
  });

  // ---------- Walkthrough data ----------

  const OUTCOMES = [
    { id: 'committed', sym: '✓', name: 'Committed', type: 'TransactionResultTypeCommitted (1)', carries: 'Snapshot, Sequence, Result',
      means: 'The attempt\'s snapshot is on the authenticated catalog ancestry, or its retained commit evidence verifies.',
      next: 'Use it. Retrying the same key as the same principal within the same catalog scope names the same transaction.' },
    { id: 'uncommitted', sym: '○', name: 'Uncommitted', type: 'TransactionResultTypeUncommitted (2)', carries: 'Reason pb.ErrorKind',
      means: 'Proven not committed for a reason other than a competing publication, such as failed admission or a fence before publishing.',
      next: 'A new attempt may be authorized.' },
    { id: 'conflicted', sym: '⇄', name: 'Conflicted', type: 'TransactionResultTypeConflicted (3)', carries: 'Current SnapshotID',
      means: 'Proven uncommitted, and another publication consumed its base.',
      next: 'Retry only by full execution on a fresh base.' },
    { id: 'indeterminate', sym: '?', name: 'Indeterminate', type: 'TransactionResultTypeIndeterminate (4)',
      carries: 'Evidence ObjectRef (zero when the attempt has no capability)',
      means: 'Resolution has not decided it; Commit and ResolveTransaction return it with a retryable IndeterminateCommit.',
      next: 'Poll or look it up with the same principal and key within the same catalog scope. Never repeat the work under another key.' }
  ];

  const EXEC = {
    pending: { id: 'pending', sym: '…', name: 'Pending', type: 'ExecutionResultTypePending (1)', carries: 'nothing (empty struct)',
      means: 'Not yet terminal. An execution state, not an outcome.', next: 'Look it up again later.' },
    read: { id: 'read', sym: '✓', name: 'ReadComplete', type: 'ExecutionResultTypeReadComplete (2)', carries: 'Snapshot, Result',
      means: 'The durable read completed at its pinned base.', next: '`Result.Size` may be 0 meaning unknown.' },
    publication: { id: 'publication', sym: '◆', name: 'PublicationComplete', type: 'ExecutionResultTypePublicationComplete (3)',
      carries: 'Outcome TransactionResult', means: 'The verified outcome is decided: Committed, Uncommitted or Conflicted.',
      next: 'Switch on `Outcome.Type()`.' }
  };

  const INTERNAL_NORM = function (op) { return '`command.InternalCommand{Version: 1, RequestedDeadline, ' + op + '}`'; };
  const ADMIN_NORM = 'The admin request with `Identity.IdempotencyKey` cleared';
  const EXEC_NORM = '`*pb.ExecuteTransactionRequest` with `IdempotencyKey` cleared; the requested deadline stays';

  const COMMANDS = [
    { id: 'exec-w', sym: '✎', name: 'Execute (writes)', by: '`FreezeRequest` + `FreezeExecute`', kind: 'KindExecute = "/iceflow.TransactionService/ExecuteTransaction"', mode: 'ModePublication', norm: EXEC_NORM, type: 'CommandTypeRequest (1)' },
    { id: 'exec-r', sym: '◎', name: 'Execute (no writes)', by: '`FreezeRequest` + `FreezeExecute`', kind: 'KindExecute = "/iceflow.TransactionService/ExecuteTransaction"', mode: 'ModeReadOnly', norm: EXEC_NORM, type: 'CommandTypeRequest (1)' },
    { id: 'grants', sym: '⚿', name: 'ReplaceGrants', by: '`FreezeReplaceGrants`', kind: '"/iceflow.admin.AccessAdminService/ReplaceGrants"', mode: 'ModePublication', norm: ADMIN_NORM, type: 'CommandTypeReplaceGrants (2)' },
    { id: 'add', sym: '+', name: 'AddMember', by: '`FreezeAddMember`', kind: '"/iceflow.admin.ClusterService/AddMember"', mode: 'ModePublication', norm: ADMIN_NORM, type: 'CommandTypeAddMember (3)' },
    { id: 'drain', sym: '↘', name: 'DrainMember', by: '`FreezeDrainMember`', kind: '"/iceflow.admin.ClusterService/DrainMember"', mode: 'ModePublication', norm: ADMIN_NORM, type: 'CommandTypeDrainMember (4)' },
    { id: 'remove', sym: '−', name: 'RemoveMember', by: '`FreezeRemoveMember`', kind: '"/iceflow.admin.ClusterService/RemoveMember"', mode: 'ModePublication', norm: ADMIN_NORM, type: 'CommandTypeRemoveMember (5)' },
    { id: 'reassign', sym: '⇆', name: 'ReassignOwners', by: '`NewReassignOwners` + `FreezeInternal`', kind: '"iceflow.internal.v1.ReassignOwners"', mode: 'ModePublication', norm: INTERNAL_NORM('ReassignOwners{TableUuids}'), type: 'CommandTypeReassignOwners (6)' },
    { id: 'recover', sym: '↺', name: 'RecoverGeneration', by: '`NewRecoverGeneration` + `FreezeInternal`', kind: '"iceflow.internal.v1.RecoverGeneration"', mode: 'ModePublication', norm: INTERNAL_NORM('RecoverGeneration{Authorization: storage.Ref{Location, Sha256 hex}}'), type: 'CommandTypeRecoverGeneration (7)' },
    { id: 'compact', sym: '▤', name: 'Compact', by: '`NewCompact` + `FreezeInternal`', kind: '"iceflow.internal.v1.Compact"', mode: 'ModePublication', norm: INTERNAL_NORM('Compact{TableUuid}'), type: 'CommandTypeCompact (8)' },
    { id: 'expire', sym: '⌛', name: 'Expire', by: '`NewExpire` + `FreezeInternal`', kind: '"iceflow.internal.v1.Expire"', mode: 'ModePublication', norm: INTERNAL_NORM('Expire{TableUuid, RetainedSnapshotIds}'), type: 'CommandTypeExpire (9)' }
  ];

  const IDENTIFY = 'id, err := store.Identify(ctx, catalog.IdentityArgs{\n\tCommand: cmd, Credential: cred, Deadline: admitted, // admitted ≤ cmd.Deadline()\n})';

  const PATHS = [
    { id: 'publish', title: 'Publish a write', sub: 'Execute with a declared write set', steps: [
      { t: 'Authenticate the caller', o: 'transport, auth', st: 'impl',
        body: ['The transport\'s unary and stream interceptors pass the call\'s credential to the `auth` router, which sends it to the one provider that claims it, without fallback, and bind the `model.Principal` it proves to the handler\'s context.',
          'A Principal is an identity value: not a credential and not an authorization decision.',
          'Implemented at this interceptor and router boundary only: service startup and the transport lifecycle (`Serve`, `StopAdmission`, `Close`) are still blueprints, so no server runs yet.'],
        types: ['Principal'] },
      { t: 'Freeze the request', o: 'model', st: 'model',
        body: ['`FreezeRequest` prewalks and deep-copies the caller\'s message, then validates and normalizes only its own copy.',
          ['Each declared table set is sorted by exact namespace, then name, and may not repeat a table. Read and write sets may overlap.',
            'Operations keep their order.',
            'The deadline is only checked to be a valid timestamp. No identity is allocated.']],
        code: 'req, err := model.FreezeRequest(ctx, principal, wire)\n// wire is still the caller\'s; req owns a normalized copy',
        types: ['Request', 'Principal', 'Query'] },
      { t: 'Bind a frozen command', o: 'model', st: 'model',
        body: ['`FreezeExecute` binds the request\'s own principal, key and requested deadline into a `FrozenCommand`.',
          ['`Kind()` is `KindExecute`.', '`Mode()` is `ModePublication` because the write set is not empty.',
            '`Normalized()` is a new copy without the idempotency key: the projection a request digest binds.']],
        code: 'cmd, err := model.FreezeExecute(ctx, req)\ncmd.Mode()     // model.ModePublication\ncmd.Deadline() // requested, not admitted',
        types: ['FrozenCommand', 'ExecutionMode', 'Command'] },
      { t: 'Identify the transaction', o: 'catalog', st: 'impl',
        body: ['The catalog durably binds the command to its transaction identity.',
          ['The `TransactionID` is derived from the catalog scope, the principal and the key.',
            'The admitted deadline is no later than the requested one, must be certainly ahead of the server and is capped at MaximumLifetime.',
            'The same request digest returns the existing identity; another digest is an IdempotencyMismatch.',
            'A new identity has no attempt yet: `id.Attempt` is 0.']],
        code: IDENTIFY, types: ['TransactionID', 'AttemptID', 'FrozenCommand'] },
      { t: 'Reserve the lane and pin', o: 'catalog', st: 'impl',
        body: ['`Reserve` allocates the new attempt and returns a `PublicationTicket`. The holder renews and releases it; nothing does that automatically.',
          '`Pin` (kind `PinWriter`) admits a lifetime registration on the current snapshot.',
          ['The `Registration` handle alone does not prove liveness; its durable record protects the pinned roots while live.',
            '`ExpiresAt` is the holder-local stop deadline: a conservative instant on this process\'s clock, distinct from the server-coordinate hard, requested and admitted deadlines. The holder must stop I/O and delivery before it.']],
        code: 'ticket, err := store.Reserve(ctx, catalog.ReserveArgs{Identity: id, Command: cmd, Credential: cred, Deadline: d})\npinned, err := store.Pin(ctx, catalog.PinArgs{\n\tKind: catalog.PinWriter, Identity: &id, Command: cmd, Plan: &plan, Reservation: &ticket, /* … */\n})\nreg := pinned.Registration',
        types: ['PublicationTicket', 'Registration', 'EffectiveSets', 'ImCatalogSnapshot'] },
      { t: 'Execute privately', o: 'transaction, engine, integrity', st: 'stub',
        body: ['Planned design: these packages are blueprints, and there is no working SQL engine yet.',
          'The attempt reads and changes an `Overlay` that falls back to its pinned base, holding `StagedTable` versions and `TableChange` entries. Published values inside it stay immutable.'],
        types: ['Overlay', 'StagedTable', 'TableChange', 'ImTable'] },
      { t: 'Prepare and commit', o: 'catalog', st: 'impl',
        body: ['`Prepare` stores the attempt\'s proposal. Preparing proves no commit.',
          '`Commit` installs it and returns a `TransactionResult`. Pick an outcome to see what it carries.'],
        code: 'proposal, err := store.Prepare(ctx, catalog.PreparedArgs{Identity: id, Command: cmd, Pin: pinned, Reservation: ticket, /* … */})\nres, err := store.Commit(ctx, catalog.CommitArgs{Proposal: proposal, Command: cmd, Credential: cred})\nswitch res.Type() { /* … */ }',
        types: ['PreparedProposal', 'TransactionResult'], chooser: 'outcome' },
      { t: 'Look it up later', o: 'catalog', st: 'impl',
        body: ['`Lookup` returns a `Receipt` whose `State` is an `ExecutionResult`.',
          'A publication\'s receipt holds its verified outcome, or Pending while it is unresolved. A Lookup receipt carries no result rows and no read tables.'],
        code: 'rcpt, err := store.Lookup(ctx, catalog.LookupArgs{\n\tCredential: cred, Principal: p, Key: key, OutcomeOnly: true,\n})',
        types: ['Receipt', 'ExecutionResult', 'PublicationComplete'], chooser: 'exec', exec: ['pending', 'publication'] }] },
    { id: 'read', title: 'Durable read', sub: 'Execute with an empty write set', steps: [
      { t: 'Freeze a read-only command', o: 'model', st: 'model',
        body: ['The same `FreezeRequest` and `FreezeExecute` calls apply.',
          '`Mode()` is `ModeReadOnly` only because the declared write set is empty.'],
        code: 'req, err := model.FreezeRequest(ctx, principal, wire) // wire.WriteSet is empty\ncmd, err := model.FreezeExecute(ctx, req)\ncmd.Mode() // model.ModeReadOnly',
        types: ['Request', 'FrozenCommand', 'ExecutionMode'] },
      { t: 'Identify the transaction', o: 'catalog', st: 'impl',
        body: ['Exactly as for a write: a derived `TransactionID`, an admitted deadline no later than the requested one, and no attempt yet.'],
        code: IDENTIFY, types: ['TransactionID', 'AttemptID'] },
      { t: 'Pin a durable read', o: 'catalog', st: 'impl',
        body: ['`Pin` with kind `PinDurableRead` always pins the current snapshot and allocates the read\'s attempt in its gate-only section.',
          ['The registration\'s `Dependencies.Writes` is empty: a durable read has none.',
            'By contrast, a cursor (`PinCursor`) has no attempt, so its Transaction, Attempt, Dependencies and Intent are zero.']],
        code: 'pinned, err := store.Pin(ctx, catalog.PinArgs{\n\tKind: catalog.PinDurableRead, Identity: &id, Command: cmd, Plan: &plan, /* … */\n})',
        types: ['Registration', 'EffectiveSets', 'AttemptID'] },
      { t: 'Run the queries', o: 'engine, query', st: 'stub',
        body: ['Planned design: these packages are blueprints.',
          'Results are frozen as `Batch` values whose rows match their own `ResultSchema`. Result labels stay ordered and opaque; they are not table field IDs.'],
        code: 'b, err := model.FreezeBatch(ctx, wireBatch) // checks widths and scalar types against its schema',
        types: ['Batch', 'ResultSchema', 'Query'] },
      { t: 'Complete the read', o: 'catalog', st: 'impl',
        body: ['`CompleteRead` stores the result and saves the attempt READ_COMPLETE at its pinned base.',
          ['Completing the same read again returns its verified receipt.',
            'A persisted reference carries no size, so `ReadComplete.Result.Size` may be 0 meaning unknown.']],
        code: 'rcpt, err := store.CompleteRead(ctx, catalog.CompleteReadArgs{\n\tIdentity: id, Command: cmd, Pin: pinned, Result: batches,\n})',
        types: ['Receipt', 'ReadComplete', 'ObjectRef'] },
      { t: 'Look it up later', o: 'catalog', st: 'impl',
        body: ['A durable read\'s receipt holds its verified completion, or Pending until it is terminal. A failed read returns its recorded failure instead.'],
        code: 'rcpt, err := store.Lookup(ctx, catalog.LookupArgs{ /* … */ OutcomeOnly: true })',
        types: ['Receipt', 'ExecutionResult', 'Pending'], chooser: 'exec', exec: ['pending', 'read'] }] },
    { id: 'control', title: 'Control & internal', sub: 'Admin requests and internal commands', steps: [
      { t: 'Freeze an admin request', o: 'model', st: 'model',
        body: ['Each admin freeze validates the principal and the request\'s `ControlIdentity`, which supplies the key and requested deadline.',
          ['`FreezeReplaceGrants` sorts the grant set\'s principals and rejects duplicates.',
            '`FreezeAddMember` requires the server-owned generation and state to be unset.']],
        code: 'cmd, err := model.FreezeReplaceGrants(ctx, principal, wire)',
        types: ['ReplaceGrants', 'AddMember', 'DrainMember', 'RemoveMember'] },
      { t: 'Build an internal command', o: 'model', st: 'model',
        body: ['Internal commands are built by constructors, placed in the `Command` union and frozen with `FreezeInternal`.',
          '`FreezeInternal` rejects a Command that was not built by an internal constructor.'],
        code: 'cp, err := model.NewCompact(ctx, tableID)\nvar c model.Command\nc.SetCompact(cp)\ncmd, err := model.FreezeInternal(ctx, model.InternalArgs{\n\tPrincipal: p, Key: key, Deadline: d, Command: c,\n})',
        types: ['InternalArgs', 'Command', 'Compact', 'Expire', 'ReassignOwners', 'RecoverGeneration'] },
      { t: 'Compare frozen commands', o: 'model', st: 'model',
        body: ['Every `FrozenCommand` answers the same questions. Pick a command.'],
        types: ['FrozenCommand', 'ExecutionMode', 'Command'], chooser: 'command' },
      { t: 'Identify and resolve', o: 'catalog', st: 'impl',
        body: ['`Identify` accepts any `FrozenCommand`. `ResolveTransaction` returns a publication transaction\'s durable outcome.',
          ['An attempt that stays unresolved returns Indeterminate with a retryable IndeterminateCommit; an unknown transaction is NotFound.',
            'The commanded work belongs to cluster and maintenance, which are blueprints.']],
        code: 'res, err := store.ResolveTransaction(ctx, id.Transaction)',
        types: ['TransactionResult', 'Indeterminate'], chooser: 'outcome' }] }
  ];

  // ---------- Walkthrough ----------

  const wtPaths = document.getElementById('wt-paths');
  const wtSteps = document.getElementById('wt-steps');
  const wtDetail = document.getElementById('wt-detail');
  const wtPrev = document.getElementById('wt-prev');
  const wtNext = document.getElementById('wt-next');
  const wtStatus = document.getElementById('wt-status');
  let stepButtons = [];

  function currentPath() {
    return PATHS.filter(function (p) { return p.id === state.path; })[0];
  }

  function renderPaths() {
    PATHS.forEach(function (p) {
      const id = 'wt-path-' + p.id;
      const input = el('input', { type: 'radio', name: 'wt-path', id: id, value: p.id, checked: p.id === state.path,
        on: { change: function () { if (input.checked) setPath(p.id); } } });
      wtPaths.appendChild(el('div', { class: 'path-option' }, [input, el('label', { for: id }, [
        el('span', { class: 'path-title', text: p.title }), el('span', { class: 'path-sub', text: p.sub })])]));
    });
  }

  function buildSteps() {
    clear(wtSteps);
    stepButtons = currentPath().steps.map(function (s, i) {
      const btn = el('button', { type: 'button', class: 'step-btn', on: { click: function () { go(i, null, true); } } },
        el('span', null, [s.t, el('span', { class: 'step-owner', text: s.o })]));
      wtSteps.appendChild(el('li', null, btn));
      return btn;
    });
  }

  function syncSteps() {
    stepButtons.forEach(function (btn, i) {
      if (i === state.step) btn.setAttribute('aria-current', 'step');
      else btn.removeAttribute('aria-current');
      btn.classList.toggle('is-done', i < state.step);
    });
  }

  function chooserOptions(s) {
    if (s.chooser === 'outcome') return OUTCOMES;
    if (s.chooser === 'exec') return s.exec.map(function (id) { return EXEC[id]; });
    return COMMANDS;
  }

  function chosen(s) {
    const opts = chooserOptions(s);
    const id = state.choice[state.path + ':' + state.step];
    return opts.filter(function (o) { return o.id === id; })[0] || opts[0];
  }

  function renderCard(host, s) {
    const o = chosen(s);
    const rows = s.chooser === 'command'
      ? [['Built by', o.by], ['Kind()', o.kind], ['Mode()', o.mode], ['Normalized()', o.norm], ['Command().Type()', o.type]]
      : [['Type()', o.type], ['Carries', o.carries], ['Means', o.means], ['Then', o.next]];
    clear(host);
    append(host, [el('h4', null, [el('span', { 'aria-hidden': 'true', text: o.sym + ' ' }), o.name]),
      el('dl', null, rows.reduce(function (acc, r) {
        acc.push(el('dt', { text: r[0] }), el('dd', null, rich(r[1])));
        return acc;
      }, []))]);
  }

  function renderChooser(s) {
    const legend = s.chooser === 'outcome' ? 'Pick an outcome (TransactionResult)'
      : s.chooser === 'exec' ? 'Pick an execution state (ExecutionResult)' : 'Pick a command';
    const current = chosen(s);
    const host = el('div', { class: 'outcome-card' });
    const fs = el('fieldset', { class: 'outcomes' }, el('legend', { text: legend }));
    chooserOptions(s).forEach(function (o) {
      const id = 'wt-choice-' + o.id;
      const input = el('input', { type: 'radio', name: 'wt-choice', id: id, value: o.id, checked: o.id === current.id,
        on: { change: function () {
          if (!input.checked) return;
          state.choice[state.path + ':' + state.step] = o.id;
          renderCard(host, s);
          updateStatus();
        } } });
      fs.appendChild(el('div', { class: 'outcome-option' }, [input, el('label', { for: id }, [
        el('span', { class: 'sym', 'aria-hidden': 'true', text: o.sym }), o.name])]));
    });
    renderCard(host, s);
    return [fs, host];
  }

  function renderStep() {
    const s = currentPath().steps[state.step];
    clear(wtDetail);
    const body = el('div', { class: 'step-body' }, s.body.map(function (b) {
      return Array.isArray(b) ? el('ul', null, b.map(function (x) { return el('li', null, rich(x)); })) : el('p', null, rich(b));
    }));
    append(wtDetail, [
      el('div', { class: 'step-meta' }, [statusBadge(s.st), el('span', { class: 'badge', text: 'Owner: ' + s.o })]),
      el('div', { class: 'detail-head' }, el('h3', { id: 'wt-detail-title', tabindex: '-1', text: s.t })),
      body,
      s.code ? el('pre', { class: 'step-code' }, el('code', { text: s.code })) : null
    ]);
    if (s.chooser) append(wtDetail, renderChooser(s));
    append(wtDetail, [el('p', { class: 'detail-label', text: 'Model types in play' }),
      el('ul', { class: 'type-chips' }, s.types.map(function (n) {
        return el('li', null, el('button', { type: 'button', class: 'type-link', text: n, on: { click: function () { showType(n); } } }));
      }))]);
  }

  function updateStatus() {
    const p = currentPath();
    const s = p.steps[state.step];
    let msg = 'Step ' + (state.step + 1) + ' of ' + p.steps.length + ' · ' + s.t;
    if (s.chooser) msg += ' · showing ' + chosen(s).name;
    wtStatus.textContent = msg;
  }

  function syncNav(from) {
    const last = currentPath().steps.length - 1;
    wtPrev.disabled = state.step === 0;
    wtNext.disabled = state.step === last;
    if (from && from.disabled) (from === wtPrev ? wtNext : wtPrev).focus();
  }

  function go(i, from, fromList) {
    const p = currentPath();
    if (i < 0 || i >= p.steps.length) return;
    state.step = i;
    syncSteps();
    renderStep();
    updateStatus();
    syncNav(from);
    if (fromList && narrow.matches) reveal(wtDetail, document.getElementById('wt-detail-title'));
  }

  function setPath(id) {
    state.path = id;
    state.step = 0;
    buildSteps();
    go(0, null, false);
  }

  wtPrev.addEventListener('click', function () { go(state.step - 1, wtPrev, false); });
  wtNext.addEventListener('click', function () { go(state.step + 1, wtNext, false); });

  // ---------- Global wiring ----------

  search.addEventListener('input', onSearch);
  search.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape' && search.value) {
      ev.preventDefault();
      search.value = '';
      onSearch();
    }
  });
  searchClear.addEventListener('click', function () {
    search.value = '';
    onSearch();
    search.focus();
  });

  document.addEventListener('keydown', function (ev) {
    if (ev.key !== '/' || ev.ctrlKey || ev.metaKey || ev.altKey || ev.defaultPrevented) return;
    const t = ev.target;
    if (t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName))) return;
    ev.preventDefault();
    search.focus();
    search.select();
  });

  renderArchMap();
  syncArchMap();
  renderArchDetail();
  renderFilters();
  renderResults();
  renderTypeDetail();
  renderTable();
  renderSchema();
  bindActions('data-table-action', tableActions, renderTable);
  bindActions('data-schema-action', schemaActions, renderSchema);
  renderPaths();
  setPath(state.path);
})();
