use tokio_postgres::{Client, Config, NoTls};

use crate::error::AppError;

pub fn validate_dsn(dsn: &str) -> Result<(), AppError> {
    if !(dsn.starts_with("postgres://") || dsn.starts_with("postgresql://")) {
        return Err(AppError::Validation(
            "dsn must start with postgres:// or postgresql://".into(),
        ));
    }

    let config: Config = dsn
        .parse()
        .map_err(|e| AppError::Validation(format!("invalid postgres dsn: {e}")))?;

    if config.get_hosts().is_empty() {
        return Err(AppError::Validation("dsn must include a host".into()));
    }

    Ok(())
}

#[allow(dead_code)]
pub async fn connect(dsn: &str) -> Result<Client, AppError> {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to connect to database: {e}")))?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });

    Ok(client)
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
        let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
        let port = listener
            .local_addr()
            .expect("local_addr should succeed")
            .port();
        drop(listener);

        let dsn = format!("postgres://postgres:postgres@127.0.0.1:{port}/dev?sslmode=disable");
        let err = connect(&dsn)
            .await
            .expect_err("unreachable database should fail");
        assert!(matches!(err, AppError::Unprocessable(_)));
    }
}
