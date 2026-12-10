// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// This software is the confidential and proprietary information of Shanghai Yunxi Technology Co, Ltd.
// You shall not disclose such confidential information and shall use it only in accordance with
// the terms of the license agreement you entered into with Shanghai Yunxi Technology Co, Ltd.

package sql_test

import (
	"context"
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/sql/mlagent"
	"gitee.com/kwbasedb/kwbase/pkg/sql/tests"
	"gitee.com/kwbasedb/kwbase/pkg/testutils/serverutils"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
)

const mlTestAgentAddress = "127.0.0.1:8973"

// TestMLIsvcStatusRefresh walks the deployment lifecycle of a model against the
// mock ML agent:
//
//	import_model -> set_active_version -> show_models
//
// The mock agent answers CreateIsvc with "Initializing" and GetBatchIsvc with
// "Ready", so the status column must end up as "Ready" once show_models has
// refreshed it.
func TestMLIsvcStatusRefresh(t *testing.T) {
	defer leaktest.AfterTest(t)()

	params, _ := tests.CreateTestServerParams()
	s, db, _ := serverutils.StartServer(t, params)
	defer s.Stopper().Stop(context.TODO())

	tlsConfig, err := s.RPCContext().GetClientTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	mls := mlagent.StartMLTestServer(t, mlTestAgentAddress, tlsConfig)
	defer mls.Stop()

	if _, err := db.Exec(`SET CLUSTER SETTING ml.agent.addr = '` + mlTestAgentAddress + `'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`SET CLUSTER SETTING ml.enabled = true`); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(`
		SELECT kwdbml.import_model(
			'public.ml_status_test', 'a model', 'regression', 'sklearn_1.3', 'python_3.10',
			'[{"name":"x","type":"float"}]', '[{"name":"y","type":"float"}]',
			'entity', 'transformer')`); err != nil {
		t.Fatal(err)
	}

	status := func() string {
		t.Helper()
		var s string
		if err := db.QueryRow(`
			SELECT status->>'status' FROM kwdbml.ml_models
			WHERE schema = 'public' AND name = 'ml_status_test'`).Scan(&s); err != nil {
			t.Fatalf("cannot read the model status: %v", err)
		}
		return s
	}

	t.Logf("status after import_model        = %q", status())

	if _, err := db.Exec(`SELECT kwdbml.set_active_version('public.ml_status_test', 1)`); err != nil {
		t.Fatal(err)
	}
	t.Logf("status after set_active_version  = %q", status())

	// show_models() is what refreshes the status of the models that are still
	// initializing.
	rows, err := db.Query(`SELECT status->>'status' FROM kwdbml.show_models() WHERE name = 'ml_status_test'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var shown []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		shown = append(shown, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	t.Logf("status shown by show_models()     = %v", shown)
	t.Logf("status in the table afterwards    = %q", status())

	if got := status(); got != "Ready" {
		t.Fatalf("model status = %q, want %q", got, "Ready")
	}
}
