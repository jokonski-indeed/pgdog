use std::time::Duration;

use tokio::{io::AsyncReadExt, time::timeout};

use crate::{
    config::load_test_auto_session,
    net::{Bind, ErrorResponse, Execute, Parameters, Parse, Sync},
};

use super::prelude::*;

#[tokio::test]
async fn session_on_demoted_auto_role_gets_fatal_and_eof() {
    load_test_auto_session();

    // The pool-level regression proves Target role assignments are immediately
    // readable through the Pool. This test injects the resulting predicate so
    // the frontend wire path needs no live PostgreSQL or Aurora.
    let mut params = Parameters::default();
    params.insert("pgdog.test_role_changed", "true");
    let mut client = SpawnedClient::new_configured(params).await;

    // A whole extended-protocol pipeline is rejected before its first splice;
    // no ParseComplete/DataRow from the first Execute may precede the FATAL.
    client.send(Parse::named("one", "SELECT 2")).await;
    client.send(Bind::new_statement("one")).await;
    client.send(Execute::new()).await;
    client.send(Parse::named("two", "SELECT 3")).await;
    client.send(Bind::new_statement("two")).await;
    client.send(Execute::new()).await;
    client.send(Sync).await;
    let messages = client.read_until('E').await;
    assert_eq!(messages.len(), 1, "pipeline executed before role preflight");
    let error = ErrorResponse::try_from(messages.last().unwrap().clone()).unwrap();

    assert_eq!(error.severity, "FATAL");
    assert_eq!(error.code, "08006");
    assert_eq!(error.message, "backend primary role changed; reconnect");

    let mut byte = [0_u8; 1];
    let read = timeout(Duration::from_secs(1), client.conn.read(&mut byte))
        .await
        .expect("frontend did not close after role-change FATAL")
        .expect("read EOF");
    assert_eq!(read, 0, "expected EOF after role-change FATAL");
}
