package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"reflect"
	"sort"
	"strings"
	"sync"

	"github.com/lib/pq"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/TykTechnologies/storage/persistent/model"
)

// Insert adds one or more objects into the database in a single batch operation.
// Returns an error if the input is empty or the insert fails.
func (d *driver) Insert(ctx context.Context, objects ...model.DBObject) error {
	if len(objects) == 0 {
		return nil
	}

	_, err := d.validateDBAndTable(objects[0])
	if err != nil {
		return err
	}

	typeKey := func(obj model.DBObject) string {
		return fmt.Sprintf("%s|%T", obj.TableName(), obj)
	}

	batches := make(map[string][]model.DBObject)

	for _, obj := range objects {
		if obj.GetObjectID() == "" {
			obj.SetObjectID(model.NewObjectID())
		}

		key := typeKey(obj)
		batches[key] = append(batches[key], obj)
	}

	// Insert each homogeneous batch
	for _, objs := range batches {
		if len(objs) == 0 {
			continue
		}

		first := objs[0]
		sliceType := reflect.SliceOf(reflect.TypeOf(first)) // []*MyStruct
		sliceValue := reflect.MakeSlice(sliceType, 0, len(objs))

		for _, obj := range objs {
			sliceValue = reflect.Append(sliceValue, reflect.ValueOf(obj))
		}

		tableName := objs[0].TableName()
		if err := d.db.WithContext(ctx).Table(tableName).Create(sliceValue.Interface()).Error; err != nil {
			return err
		}
	}

	return nil
}

// Delete removes the specified object from the database using either the provided filter
// or the object's ID. Returns an error if no rows are affected.
func (d *driver) Delete(ctx context.Context, object model.DBObject, filters ...model.DBM) error {
	tableName, err := d.validateDBAndTable(object)
	if err != nil {
		return err
	}

	// Check if we have multiple filters
	if len(filters) > 1 {
		return ErrorMultipleDBM
	}

	db := d.db.WithContext(ctx).Table(tableName)

	// If we have a filter, use our translator function
	if len(filters) == 1 {
		db, err = d.translateQuery(db, filters[0], object)
		if err != nil {
			return err
		}
	} else if object.GetObjectID() != "" {
		// If no filter is provided, use the object's ID as the filter
		id := object.GetObjectID()
		db = db.Where("id = ?", id.Hex())
	}

	// Execute the DELETE operation
	result := db.Delete(object)
	if result.Error != nil {
		return result.Error
	}

	// Check if any rows were affected
	if result.RowsAffected == 0 {
		return sql.ErrNoRows
	}

	return nil
}

// Update applies changes from the given object to the database, using either the provided filter
// or the object's ID. Excludes ID fields and returns an error if no rows are affected.
func (d *driver) Update(ctx context.Context, object model.DBObject, filters ...model.DBM) error {
	tableName, err := d.validateDBAndTable(object)
	if err != nil {
		return err
	}

	if len(filters) > 1 {
		return ErrorMultipleDBM
	}

	tx := d.db.WithContext(ctx).Table(tableName)

	// Apply filters
	if len(filters) == 1 {
		tx, err = d.translateQuery(tx, filters[0], object)
		if err != nil {
			return err
		}
	} else {
		id := object.GetObjectID()
		if id == "" {
			return errors.New("no filter provided and object has no ID")
		}

		tx = tx.Where("id = ?", id.Hex())
	}

	// Select("*") makes Updates write every field, including zero values,
	// preserving Save's replace-all semantics, while Omit keeps the primary key
	// out of the SET clause. Unlike Save, Updates never falls back to INSERT
	// when the WHERE clause matches nothing, so this single atomic UPDATE can't
	// create ghost rows under concurrent deletes and makes RowsAffected a
	// reliable existence signal.
	result := tx.Select("*").Omit("id").Updates(object)
	if result.Error != nil {
		return result.Error
	}

	if result.RowsAffected == 0 {
		return sql.ErrNoRows
	}

	return nil
}

/*
BulkUpdate function is designed to efficiently update multiple objects in the database.
It has two main operational modes:
- With Filter: When a filter is provided, it updates all records matching the filter with
the values from the provided objects.
This is useful for batch updates where multiple records need to be updated based on a common condition.
- Without Filter: When no filter is provided, it updates each object individually based on its ID.
This is useful for updating a collection of specific records with different values.
*/
func (d *driver) BulkUpdate(ctx context.Context, objects []model.DBObject, filters ...model.DBM) error {
	if d.db == nil {
		return ErrorSessionClosed
	}

	if len(objects) == 0 {
		return ErrorEmptyRow
	}

	if len(filters) > 1 {
		return ErrorMultipleDBM
	}

	// Start a transaction
	tx := d.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return tx.Error
	}

	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
			panic(r) // re-throw panic after rollback
		}
	}()

	tableName := objects[0].TableName()
	if tableName == "" {
		tx.Rollback()
		return ErrorEmptyTableName
	}

	if len(filters) == 1 {
		// Extract update values from the first object
		updateData, err := objectToMap(objects[0])
		if err != nil {
			tx.Rollback()
			return err
		}

		// Remove ID fields from update data
		delete(updateData, "_id")
		delete(updateData, "id")

		if len(updateData) == 0 {
			tx.Rollback()
			return nil // Nothing to update
		}

		// The filter goes through the same translator as every other operation,
		// so _id, $or and operators select rows exactly as they do for Query.
		query, err := d.translateQuery(tx.Table(tableName), filters[0], objects[0])
		if err != nil {
			tx.Rollback()
			return err
		}

		result := query.Updates(updateData)
		if result.Error != nil {
			tx.Rollback()
			return result.Error
		}
	} else {
		for _, obj := range objects {
			id := obj.GetObjectID()
			if id == "" {
				continue // Skip objects without ID
			}

			// Extract update values
			updateData, err := objectToMap(obj)
			if err != nil {
				tx.Rollback()
				return err
			}

			// Remove ID fields from update data
			delete(updateData, "_id")
			delete(updateData, "id")

			if len(updateData) == 0 {
				continue // Nothing to update
			}

			// Update by ID
			result := tx.Table(tableName).Where("id = ?", id.Hex()).Updates(updateData)
			if result.Error != nil {
				tx.Rollback()
				return result.Error
			}

			// Check if any rows were affected
			if result.RowsAffected == 0 {
				tx.Rollback()
				return sql.ErrNoRows
			}
		}
	}

	// Commit the transaction
	return tx.Commit().Error
}

// UpdateAll updates all rows in the database matching the given query with the provided update values.
// Returns an error if the operation fails or the inputs are invalid.
func (d *driver) UpdateAll(ctx context.Context, row model.DBObject, query, update model.DBM) error {
	tableName, err := d.validateDBAndTable(row)
	if err != nil {
		return err
	}

	// Check if update is empty
	if len(update) == 0 {
		return nil // Nothing to update
	}

	// Start a transaction
	tx := d.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return tx.Error
	}

	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
			panic(r) // re-throw panic after rollback
		}
	}()

	db := tx.Table(tableName)

	if hasFilter(query) {
		db, err = d.translateQuery(db, query, row)
		if err != nil {
			tx.Rollback()
			return err
		}
	} else {
		db = db.Session(&gorm.Session{AllowGlobalUpdate: true})
	}

	_, updateMap, err := d.applyMongoUpdateOperators(db, update)
	if err != nil {
		tx.Rollback()
		return err
	}

	if len(updateMap) == 0 {
		tx.Rollback()
		return nil // Nothing to update
	}

	result := db.Updates(updateMap)
	if result.Error != nil {
		tx.Rollback()
		return result.Error
	}

	// Check if any rows were affected
	if result.RowsAffected == 0 {
		tx.Rollback()
		return sql.ErrNoRows
	}

	// Commit the transaction
	return tx.Commit().Error
}

func (d *driver) Upsert(ctx context.Context, row model.DBObject, query, update model.DBM) error {
	tableName, err := d.validateDBAndTable(row)
	if err != nil {
		return err
	}

	originalID := row.GetObjectID()

	lockKey, err := upsertLockKey(tableName, query)
	if err != nil {
		return err
	}

	// Callers in this process queue here, before taking a connection. Without
	// it every caller waiting on the advisory lock below would hold one pool
	// connection for the whole wait.
	release, err := acquireUpsertGate(ctx, lockKey)
	if err != nil {
		return err
	}
	defer release()

	// Transaction auto-commits when the callback returns nil and rolls back on
	// any returned error or panic, so each early return cleans up the tx and the
	// advisory lock (which is transaction-scoped) without an explicit Rollback.
	return d.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// pg_advisory_xact_lock serializes concurrent Upserts that use the same
		// (table, query) pair across processes; it is released automatically
		// when the tx ends.
		// It does NOT protect against Upserts reaching the same row through a
		// different filter, or writers bypassing Upsert (Insert, raw SQL) —
		// uniqueness beyond the primary key is not enforced at the schema level.
		if err := tx.Exec("SELECT pg_advisory_xact_lock(?)", lockKey).Error; err != nil {
			return err
		}

		_, updateMap, err := d.applyMongoUpdateOperators(tx, update)
		if err != nil {
			return err
		}

		id, found, err := d.upsertTarget(tx, tableName, query, row)
		if err != nil {
			return err
		}

		if found {
			if err := updateByID(tx, tableName, row, id, updateMap); err != nil {
				return err
			}

			if originalID != "" {
				row.SetObjectID(originalID)
			}

			return nil
		}

		ensureID(originalID, row, query)

		newRow := cloneDBObject(row)

		mergeQueryFields(newRow, query)

		applyUpdateToNewObject(newRow, update)

		if err := tx.Table(tableName).Create(newRow).Error; err != nil {
			return err
		}

		copyStructValues(newRow, row)

		if originalID != "" {
			row.SetObjectID(originalID)
		}

		return nil
	})
}

// upsertTarget returns the primary key of the one row an Upsert changes, as
// Mongo's findAndModify changes a single document even when the query matches
// several. The lowest key wins, and the row stays locked until the transaction
// ends so a concurrent writer cannot delete it in between.
func (d *driver) upsertTarget(tx *gorm.DB, table string, query model.DBM, row model.DBObject) (string, bool, error) {
	db, err := d.translateQuery(tx.Table(table), query, row)
	if err != nil {
		return "", false, err
	}

	idColumn := idColumnOf(row, tx)

	var ids []string

	err = db.Clauses(clause.Locking{Strength: "UPDATE"}).
		Order(pq.QuoteIdentifier(idColumn)).
		Limit(1).
		Pluck(idColumn, &ids).Error
	if err != nil {
		return "", false, err
	}

	if len(ids) == 0 {
		return "", false, nil
	}

	return ids[0], true, nil
}

// updateByID applies updateMap to the row with primary key id and reads it back
// into row. Addressing the row by key, not by the Upsert query, still finds it
// when the update changes a field the query filters on.
func updateByID(tx *gorm.DB, table string, row model.DBObject, id string, updateMap map[string]interface{}) error {
	idColumn := idColumnOf(row, tx)
	byID := map[string]interface{}{idColumn: id}

	if len(updateMap) > 0 {
		if err := tx.Table(table).Where(byID).Updates(updateMap).Error; err != nil {
			return err
		}
	}

	return tx.Table(table).Where(byID).First(row).Error
}

func ensureID(originalID model.ObjectID, row model.DBObject, query model.DBM) {
	if originalID != "" {
		row.SetObjectID(originalID)
	} else if id := queryID(query); id != "" {
		row.SetObjectID(id)
	}

	if row.GetObjectID() == "" {
		row.SetObjectID(model.NewObjectID())
	}
}

// queryID returns the record ID a query selects by, under either the id or
// the Mongo _id key, or "" when the query does not select by ID.
func queryID(query model.DBM) model.ObjectID {
	for _, key := range []string{"id", "_id"} {
		switch id := query[key].(type) {
		case model.ObjectID:
			if id != "" {
				return id
			}
		case string:
			if id != "" {
				return model.ObjectIDHex(id)
			}
		}
	}

	return ""
}

func cloneDBObject(row model.DBObject) model.DBObject {
	newRow := reflect.New(reflect.TypeOf(row).Elem()).Interface().(model.DBObject)
	newRow.SetObjectID(row.GetObjectID())

	return newRow
}

func mergeQueryFields(row model.DBObject, query model.DBM) {
	for k, v := range query {
		if strings.HasPrefix(k, "_") || k == "$or" {
			continue
		}

		setField(row, k, v) // keeps reflection logic isolated
	}
}

// Helper function to set a field in a struct using reflection
func setField(obj interface{}, name string, value interface{}) {
	structValue := reflect.ValueOf(obj)
	if structValue.Kind() != reflect.Ptr {
		return
	}

	structElem := structValue.Elem()
	if structElem.Kind() != reflect.Struct {
		return
	}

	fieldName := toPascalCase(name)

	field := structElem.FieldByName(fieldName)
	if !field.IsValid() || !field.CanSet() {
		return
	}

	valueVal := reflect.ValueOf(value)

	if valueVal.Type().AssignableTo(field.Type()) {
		field.Set(valueVal)
	} else if valueVal.Type().ConvertibleTo(field.Type()) {
		field.Set(valueVal.Convert(field.Type()))
	}
}

func toPascalCase(s string) string {
	c := cases.Title(language.English)
	s = strings.ReplaceAll(s, "_", " ")
	s = c.String(s)

	return strings.ReplaceAll(s, " ", "")
}

func copyStructValues(src, dst interface{}) {
	srcVal := reflect.ValueOf(src)
	dstVal := reflect.ValueOf(dst)

	if srcVal.Kind() == reflect.Ptr {
		srcVal = srcVal.Elem()
	}

	if dstVal.Kind() == reflect.Ptr {
		dstVal = dstVal.Elem()
	}

	if srcVal.Kind() != reflect.Struct || dstVal.Kind() != reflect.Struct {
		return
	}

	for i := 0; i < srcVal.NumField(); i++ {
		srcField := srcVal.Field(i)

		fieldName := srcVal.Type().Field(i).Name

		dstField := dstVal.FieldByName(fieldName)
		if dstField.IsValid() && dstField.CanSet() {
			if srcField.Type().AssignableTo(dstField.Type()) {
				dstField.Set(srcField)
			} else if srcField.Type().ConvertibleTo(dstField.Type()) {
				dstField.Set(srcField.Convert(dstField.Type()))
			}
		}
	}
}

// upsertLockKey returns a stable int64 advisory-lock key for a table+query pair.
// Keys are sorted so the result is independent of map iteration order, and values
// are JSON-marshaled for a canonical, type-safe representation.
//
// A value that cannot be JSON-marshaled is rejected rather than hashed via a
// non-canonical fallback: an ambiguous representation (e.g. fmt's "%v" for
// pointers or structs with unexported fields) could make distinct queries hash
// to the same key (false lock contention, a DoS vector on attacker-controlled
// input) or the same query hash differently (a missed lock, reintroducing the
// race the lock exists to prevent). Callers must therefore use JSON-serializable
// query values.
func upsertLockKey(tableName string, query model.DBM) (int64, error) {
	h := fnv.New64a()
	h.Write([]byte(tableName))

	keys := make([]string, 0, len(query))
	for k := range query {
		keys = append(keys, k)
	}

	sort.Strings(keys)

	for _, k := range keys {
		h.Write([]byte(k))

		b, err := json.Marshal(query[k])
		if err != nil {
			return 0, fmt.Errorf("cannot build upsert lock key: query value for %q is not JSON-serializable: %w", k, err)
		}

		h.Write(b)
	}

	return int64(h.Sum64()), nil
}

// upsertGate queues this process's upserts of one advisory-lock key. refs
// counts holders and waiters so the gate is dropped once nobody needs it.
type upsertGate struct {
	slot chan struct{}
	refs int
}

var (
	upsertGatesMu sync.Mutex
	upsertGates   = map[int64]*upsertGate{}
)

// acquireUpsertGate blocks until no other upsert in this process holds lockKey,
// or ctx ends, and returns the function that frees it. Only upserts of the same
// key wait for each other; correctness across processes comes from the advisory lock.
func acquireUpsertGate(ctx context.Context, lockKey int64) (func(), error) {
	upsertGatesMu.Lock()

	gate, ok := upsertGates[lockKey]
	if !ok {
		gate = &upsertGate{slot: make(chan struct{}, 1)}
		upsertGates[lockKey] = gate
	}

	gate.refs++
	upsertGatesMu.Unlock()

	leave := func() {
		upsertGatesMu.Lock()
		defer upsertGatesMu.Unlock()

		gate.refs--
		if gate.refs == 0 {
			delete(upsertGates, lockKey)
		}
	}

	select {
	case gate.slot <- struct{}{}:
		return func() {
			<-gate.slot
			leave()
		}, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

// applyUpdateToNewObject writes an Upsert's update into the row it inserts.
// $set values are stored as given; an $inc starts from zero, so the new row
// holds the increment itself, as in Mongo.
func applyUpdateToNewObject(obj model.DBObject, update model.DBM) {
	for _, operator := range []string{"$set", "$inc"} {
		switch fields := update[operator].(type) {
		case map[string]interface{}:
			for k, v := range fields {
				setField(obj, k, v)
			}
		case model.DBM:
			for k, v := range fields {
				setField(obj, k, v)
			}
		}
	}
}
