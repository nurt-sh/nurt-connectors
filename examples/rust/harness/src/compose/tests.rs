use super::*;

#[test]
fn the_project_the_service_and_its_login_are_read() {
    let compose = Compose::parse(
        "\
# A comment.
name: alpha-load
services:
  postgres:
    image: docker.io/library/postgres:18@sha256:00
    environment:
      POSTGRES_USER: loader
      POSTGRES_PASSWORD: throwaway
      POSTGRES_DB: loads
    ports:
      - \"127.0.0.1:54329:5432\"
",
    );
    assert_eq!(compose.name.as_deref(), Some("alpha-load"));
    assert_eq!(compose.services, ["postgres"]);
    assert_eq!(compose.user.as_deref(), Some("loader"));
    assert_eq!(compose.password.as_deref(), Some("throwaway"));
    assert_eq!(compose.database.as_deref(), Some("loads"));
    assert_eq!(compose.port.as_deref(), Some("54329"));
    assert!(Compose::field(compose.port.as_deref(), "a port").is_ok());
    assert!(Compose::field(None, "a port").is_err());
}
