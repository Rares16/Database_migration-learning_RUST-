use tokio_postgres::{Client, Config, NoTls};

use crate::error::AppError;

pub fn validate_dsn(database_dsn: &str) -> Result<(), AppError> {
    if !(database_dsn.starts_with("postgres://") || database_dsn.starts_with("postgresql://")) {
        return Err(AppError::Validation(
            "dsn must start with postgres:// or postgresql://".into(),
        ));
    }

    let parsed_config: Config = database_dsn.parse().map_err(|parse_error| {
        AppError::Validation(format!("invalid postgres dsn: {parse_error}"))
    })?;

    if parsed_config.get_hosts().is_empty() {
        return Err(AppError::Validation("dsn must include a host".into()));
    }

    Ok(())
}

pub async fn connect(database_dsn: &str) -> Result<Client, AppError> {
    let (postgres_client, connection_task) = tokio_postgres::connect(database_dsn, NoTls)
        .await
        .map_err(|connect_error| {
            AppError::Unprocessable(format!("failed to connect to database: {connect_error}"))
        })?;

    tokio::spawn(async move {
        if let Err(connection_error) = connection_task.await {
            eprintln!("postgres connection error: {connection_error}");
        }
    });

    Ok(postgres_client)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn validate_dsn_accepts_valid_postgres_urls() {
        assert!(validate_dsn("postgres://postgres:postgres@db:5432/dev?sslmode=disable").is_ok());
        assert!(validate_dsn("postgresql://user:pass@localhost:5432/app").is_ok());
    }

    #[test]
    fn validate_dsn_rejects_invalid_urls() {
        assert!(matches!(validate_dsn(""), Err(AppError::Validation(_))));
        assert!(matches!(
            validate_dsn("mysql://localhost/dev"),
            Err(AppError::Validation(_))
        ));
        assert!(matches!(
            validate_dsn("postgres://"),
            Err(AppError::Validation(_))
        ));
    }

    #[tokio::test]
    async fn connect_returns_unprocessable_when_database_is_unreachable() {
        let ephemeral_listener =
            TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
        let unused_port = ephemeral_listener
            .local_addr()
            .expect("local_addr should succeed")
            .port();
        drop(ephemeral_listener);

        let unreachable_dsn =
            format!("postgres://postgres:postgres@127.0.0.1:{unused_port}/dev?sslmode=disable");
        let connect_error = connect(&unreachable_dsn)
            .await
            .expect_err("unreachable database should fail");
        assert!(matches!(connect_error, AppError::Unprocessable(_)));
    }
}
