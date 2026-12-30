package catalog_test

import (
	"fmt"
	"math"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
)

// These checks cover the version-one fixture contract, not backend validation
// or authority to perform the operations described by a record.
func checkRecord(m proto.Message) error {
	return walk(m.ProtoReflect(), func(m protoreflect.Message) error {
		switch v := m.Interface().(type) {
		case *storage.IdentityRecord:
			if after(v.CreatedAt, v.AdmittedDeadline) || after(v.AdmittedDeadline, v.RequestedDeadline) {
				return fmt.Errorf("identity deadline order")
			}
		case *storage.StatusRecord:
			return checkStatus(v)
		case *storage.IntentRecord:
			if after(v.CreatedAt, v.AbsoluteDeadline) {
				return fmt.Errorf("intent deadline order")
			}
			if v.ExecutionMode == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
				if v.ReservationTicketId == nil || !uuidText.MatchString(*v.ReservationTicketId) {
					return fmt.Errorf("publication intent lacks reservation")
				}
			} else if v.ReservationTicketId != nil || len(v.EffectiveWrites) != 0 || len(v.OutputPrefixes) != 1 {
				return fmt.Errorf("read-only intent has publication state")
			}
		case *storage.ValidatedTable:
			if v.Before == nil && v.After == nil {
				return fmt.Errorf("validated table has no image")
			}
			if v.Before != nil && v.Before.TableUuid != v.TableUuid || v.After != nil && v.After.TableUuid != v.TableUuid {
				return fmt.Errorf("validated table UUID mismatch")
			}
		case *storage.ValidationRecord:
			if v.ValidatorVersion != 1 || v.State != storage.ValidationState_VALIDATION_STATE_VALID ||
				v.Mode == storage.ValidationMode_VALIDATION_MODE_GENESIS {
				return fmt.Errorf("invalid ordinary validation receipt")
			}
			if v.Mode == storage.ValidationMode_VALIDATION_MODE_CONTROL && v.BaseTableStateSha256 != v.FinalTableStateSha256 {
				return fmt.Errorf("control receipt changes table state")
			}
		case *storage.GenesisValidationRecord:
			if v.ValidatorVersion != 1 || v.State != storage.ValidationState_VALIDATION_STATE_VALID ||
				v.Mode != storage.ValidationMode_VALIDATION_MODE_GENESIS {
				return fmt.Errorf("invalid genesis receipt")
			}
		case *storage.GenerationRecord:
			if v.GetGenesis() != nil && len(v.Assignments) != 0 {
				return fmt.Errorf("genesis generation has assignments")
			}
		case *storage.AuthorizationRecord:
			if v.Signature != nil && *v.Signature == "" {
				return fmt.Errorf("present authorization signature is empty")
			}
		case *storage.AuthorizationBody:
			if !before(v.NotBefore, v.ExpiresAt) || after(v.IssuedAt, v.ExpiresAt) {
				return fmt.Errorf("authorization validity order")
			}
		case *storage.Registration:
			if after(v.ExpiresAt, v.AbsoluteDeadline) {
				return fmt.Errorf("registration exceeds hard deadline")
			}
			hasAttempt := v.Attempt != nil
			hasIntent := hasAttempt && v.Attempt.Intent != nil
			if hasIntent != (len(v.OutputPrefixes) != 0) {
				return fmt.Errorf("registration intent/output protection mismatch")
			}
			switch v.Kind {
			case storage.RegistrationKind_REGISTRATION_KIND_WRITER:
				if !hasIntent {
					return fmt.Errorf("writer registration lacks intent")
				}
			case storage.RegistrationKind_REGISTRATION_KIND_READER:
				if hasAttempt && !hasIntent {
					return fmt.Errorf("durable reader lacks intent")
				}
			case storage.RegistrationKind_REGISTRATION_KIND_RESULT:
				if !hasAttempt || hasIntent {
					return fmt.Errorf("result registration attempt/intent mismatch")
				}
			}
		case *storage.Reservation:
			if after(v.ExpiresAt, v.HardDeadline) {
				return fmt.Errorf("reservation exceeds hard deadline")
			}
		case *storage.FenceEvidence:
			if sha(v.PointerBytes) != v.PointerSha256 {
				return fmt.Errorf("fence pointer hash mismatch")
			}
			current := &storage.CurrentRecord{}
			if err := decodeStrict(v.PointerBytes, current); err != nil {
				return err
			}
			if err := checkFixtureMessage(current); err != nil {
				return err
			}
			if !proto.Equal(v.Ancestry[0], currentSnapshotRef(current)) {
				return fmt.Errorf("fence ancestry does not start at observed pointer")
			}
			for i := 1; i < len(v.Ancestry); i++ {
				if v.Ancestry[i-1].Sequence <= v.Ancestry[i].Sequence {
					return fmt.Errorf("fence ancestry is not decreasing")
				}
			}
		case *storage.Candidate:
			if v.Object.Role == storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT ||
				strings.Contains(v.Object.Location, "/control/") || strings.Contains(v.Object.Location, "/catalog/") ||
				v.Reason == storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED && v.Object.Role != storage.ObjectRole_OBJECT_ROLE_RESULT {
				return fmt.Errorf("ineligible deletion candidate")
			}
		case *storage.SweepRecord:
			if v.FreezeSnapshot.Sequence != v.FreezeSequence {
				return fmt.Errorf("sweep freeze sequence mismatch")
			}
		case *storage.KeySchema:
			if v.SemanticsVersion != 1 {
				return fmt.Errorf("unsupported key semantics")
			}
			seen := map[int32]bool{}
			for _, field := range v.Fields {
				if field.FieldId <= 0 || field.FieldId > math.MaxInt32-200 || seen[field.FieldId] {
					return fmt.Errorf("invalid or duplicate index key field")
				}
				seen[field.FieldId] = true
				switch kind := field.Type.Kind.(type) {
				case *pb.DataType_Primitive:
					if kind.Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 || kind.Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 {
						return fmt.Errorf("floating-point index keys are unsupported")
					}
				case *pb.DataType_Decimal, *pb.DataType_FixedBytes:
				default:
					return fmt.Errorf("compound index keys are unsupported")
				}
			}
		case *storage.IndexManifestRecord:
			if v.State != storage.IndexManifestState_INDEX_MANIFEST_STATE_COMPLETE {
				return fmt.Errorf("index manifest is not complete")
			}
			digest, err := hsem("key_schema", &storage.KeySchemaPreimage{FormatVersion: 1, KeySchema: v.KeySchema})
			if err != nil {
				return err
			}
			if digest != v.KeySchemaSha256 || v.GetEmpty() != nil && len(v.Runs) != 0 {
				return fmt.Errorf("index key-schema hash or empty-state mismatch")
			}
		case *storage.InventoryRecord:
			for _, object := range v.Objects {
				if object.Role == storage.ObjectRole_OBJECT_ROLE_RESULT || object.Role == storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT {
					return fmt.Errorf("table inventory contains a result or catalog snapshot")
				}
			}
		case *pb.Constraint:
			if v.InitiallyDeferred && !v.Deferrable || v.Deferrable && (v.GetNotNull() != nil || v.GetCheck() != nil) {
				return fmt.Errorf("invalid constraint deferral")
			}
		case *storage.ConstraintDefinitionPreimage:
			if v.InitiallyDeferred && !v.Deferrable || v.Deferrable && (v.GetNotNull() != nil || v.GetCheck() != nil) {
				return fmt.Errorf("invalid constraint deferral")
			}
		case *pb.NotNullConstraint:
			if v.FieldId <= 0 {
				return fmt.Errorf("not-null constraint field ID is not positive")
			}
		case *pb.KeyConstraint:
			return checkFieldIDs(v.FieldIds, true)
		case *pb.ForeignKeyConstraint:
			return checkFieldIDs(v.ChildFieldIds, false)
		case *pb.Batch:
			for _, row := range v.Rows {
				if len(row.Values) != len(v.Schema.Columns) {
					return fmt.Errorf("result row width mismatch")
				}
				for i, value := range row.Values {
					if !proto.Equal(value.Type, v.Schema.Columns[i].Type) {
						return fmt.Errorf("result column %d type mismatch", i)
					}
					if err := checkResultScalar(value); err != nil {
						return err
					}
				}
			}
		case *pb.DataType:
			switch kind := v.Kind.(type) {
			case *pb.DataType_Primitive:
				if kind.Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
					return fmt.Errorf("unspecified logical scalar type")
				}
			case *pb.DataType_Decimal:
				if kind.Decimal == nil || kind.Decimal.Precision < 1 || kind.Decimal.Precision > 38 ||
					kind.Decimal.Scale > kind.Decimal.Precision {
					return fmt.Errorf("invalid decimal type")
				}
			case *pb.DataType_FixedBytes:
				if kind.FixedBytes == 0 {
					return fmt.Errorf("zero fixed-byte width")
				}
			}
		}
		return nil
	})
}

func before(a, b *timestamppb.Timestamp) bool {
	return a.AsTime().Before(b.AsTime())
}

func after(a, b *timestamppb.Timestamp) bool {
	return a.AsTime().After(b.AsTime())
}

func checkStatus(s *storage.StatusRecord) error {
	var previous, active uint64
	var succeeded bool
	for _, a := range s.Attempts {
		if succeeded {
			return fmt.Errorf("attempt follows an already successful identity")
		}
		if a.AttemptId <= previous {
			return fmt.Errorf("attempt history is not strictly increasing")
		}
		previous = a.AttemptId
		terminal := a.Phase == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL
		if !terminal {
			if active != 0 {
				return fmt.Errorf("multiple active attempts")
			}
			active = a.AttemptId
		}
		pub := s.ExecutionMode == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION
		capability := a.Capability != nil
		if capability && !pub {
			return fmt.Errorf("read attempt has a publication capability")
		}
		if a.Result != nil && a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED &&
			a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE {
			return fmt.Errorf("result on an unsuccessful attempt")
		}
		if !terminal {
			if a.CommitAck != nil || a.FenceEvidence != nil || a.ReadCompletion != nil || a.ReadStop != nil || a.Reason != nil {
				return fmt.Errorf("nonterminal attempt has terminal evidence")
			}
			switch a.Phase {
			case storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING:
				if a.Execution != nil || capability || a.MayPublish || a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING {
					return fmt.Errorf("admitting attempt has execution/publication state")
				}
			case storage.AttemptPhase_ATTEMPT_PHASE_NEW, storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING:
				if a.Execution == nil || capability || a.MayPublish || a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING {
					return fmt.Errorf("invalid pre-publication attempt")
				}
			case storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING:
				if !pub || a.Execution == nil || !capability || !a.MayPublish || a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING {
					return fmt.Errorf("prepared attempt lacks publication capability")
				}
			case storage.AttemptPhase_ATTEMPT_PHASE_STOPPING, storage.AttemptPhase_ATTEMPT_PHASE_RESOLVING:
				if a.Execution == nil || a.MayPublish != capability ||
					(a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING &&
						(a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_INDETERMINATE || !capability)) {
					return fmt.Errorf("invalid stopping/resolving state")
				}
			default:
				return fmt.Errorf("invalid attempt phase")
			}
			continue
		}
		if a.MayPublish {
			return fmt.Errorf("terminal attempt may still publish")
		}
		ack, fence, read, stopped := a.CommitAck != nil, a.FenceEvidence != nil, a.ReadCompletion != nil, a.ReadStop != nil
		switch a.Outcome {
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED:
			if !pub || a.Execution == nil || !capability || a.Result == nil || ack == fence || read || stopped || a.Reason != nil {
				return fmt.Errorf("committed attempt lacks unique publication evidence")
			}
			if ack && a.CommitAck.PublicationLeaseId != a.Capability.PublicationLeaseId ||
				fence && a.FenceEvidence.Ancestry[0].Sequence == 0 {
				return fmt.Errorf("commit evidence does not identify a publication")
			}
			succeeded = true
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED, storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED:
			reasonRequired := a.Outcome == storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED
			if !pub || a.Execution == nil || !fence || ack || read || stopped || (a.Reason != nil) != reasonRequired {
				return fmt.Errorf("negative publication outcome lacks fence/reason")
			}
			if !reasonRequired && (a.FenceEvidence.PointerEtag == a.Execution.BaseEtag || len(a.FenceEvidence.Ancestry) < 2) {
				return fmt.Errorf("conflict lacks a competing publication")
			}
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE:
			if pub || a.Execution == nil || a.Result == nil || !read || ack || fence || stopped || a.Reason != nil {
				return fmt.Errorf("read completion has invalid evidence")
			}
			succeeded = true
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED:
			if pub || a.Execution == nil || !stopped || a.Reason == nil || ack || fence || read {
				return fmt.Errorf("read failure lacks stopped-I/O evidence")
			}
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED:
			if a.Execution != nil || capability || a.Reason == nil || ack || fence || read || stopped {
				return fmt.Errorf("admission failure has execution state")
			}
		default:
			return fmt.Errorf("terminal attempt has nonterminal outcome")
		}
		if fence && capability && a.FenceEvidence.LeaseId == a.Capability.PublicationLeaseId {
			return fmt.Errorf("fence reuses the publication lease")
		}
	}
	if active == 0 && s.ActiveAttempt != nil || active != 0 && (s.ActiveAttempt == nil || *s.ActiveAttempt != active) {
		return fmt.Errorf("active attempt marker disagrees with history")
	}
	return nil
}

func currentSnapshotRef(c *storage.CurrentRecord) *storage.SnapshotRef {
	if g := c.GetGenesis(); g != nil {
		return &storage.SnapshotRef{SnapshotId: g.SnapshotId, Location: g.SnapshotLocation, Sha256: g.SnapshotSha256}
	}
	p := c.GetPublished()
	return &storage.SnapshotRef{
		SnapshotId: p.Body.SnapshotId, Location: p.Body.SnapshotLocation, Sha256: p.SnapshotSha256, Sequence: p.Body.Sequence,
	}
}

func checkFieldIDs(ids []int32, distinct bool) error {
	if len(ids) == 0 {
		return fmt.Errorf("constraint field list is empty")
	}
	seen := map[int32]bool{}
	for _, id := range ids {
		if id <= 0 || distinct && seen[id] {
			return fmt.Errorf("constraint field ID is nonpositive or a forbidden duplicate")
		}
		seen[id] = true
	}
	return nil
}

func checkResultScalar(s *pb.Scalar) error {
	if s.GetNull() != nil {
		return nil
	}
	switch k := s.Type.Kind.(type) {
	case *pb.DataType_Primitive:
		switch k.Primitive {
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
			if _, ok := s.Value.(*pb.Scalar_Boolean); ok {
				return nil
			}
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
			if value, ok := s.Value.(*pb.Scalar_Integer); ok &&
				(k.Primitive != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 || value.Integer >= math.MinInt32 && value.Integer <= math.MaxInt32) {
				return nil
			}
		case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
			if _, ok := s.Value.(*pb.Scalar_Float32Bits); ok {
				return nil
			}
		case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
			if _, ok := s.Value.(*pb.Scalar_Float64Bits); ok {
				return nil
			}
		case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
			if _, ok := s.Value.(*pb.Scalar_Text); ok {
				return nil
			}
		case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
			if _, ok := s.Value.(*pb.Scalar_Binary); ok {
				return nil
			}
		case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
			if value, ok := s.Value.(*pb.Scalar_Uuid); ok && len(value.Uuid) == 16 {
				return nil
			}
		case pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
			if value, ok := s.Value.(*pb.Scalar_Temporal); ok {
				if k.Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_DATE && (value.Temporal < math.MinInt32 || value.Temporal > math.MaxInt32) ||
					k.Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_TIME && (value.Temporal < 0 || value.Temporal >= 86400000000) {
					return fmt.Errorf("temporal scalar outside logical range")
				}
				return nil
			}
		}
	case *pb.DataType_FixedBytes:
		if value, ok := s.Value.(*pb.Scalar_Binary); ok && k.FixedBytes > 0 && uint64(len(value.Binary)) == uint64(k.FixedBytes) {
			return nil
		}
	case *pb.DataType_Decimal:
		if value, ok := s.Value.(*pb.Scalar_Decimal); ok && k.Decimal.Precision >= 1 && k.Decimal.Precision <= 38 &&
			k.Decimal.Scale <= k.Decimal.Precision {
			digits := strings.TrimPrefix(value.Decimal, "-")
			if digits != "" && len(digits) <= int(k.Decimal.Precision) &&
				(digits == "0" || digits[0] != '0') && value.Decimal != "-0" &&
				strings.Trim(digits, "0123456789") == "" {
				return nil
			}
		}
	}
	return fmt.Errorf("scalar arm does not match its supported logical type")
}
