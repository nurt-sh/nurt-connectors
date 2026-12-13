use super::*;

#[test]
fn a_connection_string_is_held_to_compose_s_part_by_part() {
    let compose = Compose::parse(
        "\
name: alpha-load
services:
  postgres:
    environment:
      POSTGRES_USER: loader
      POSTGRES_PASSWORD: throwaway
      POSTGRES_DB: loads
    ports:
      - \"127.0.0.1:54329:5432\"
",
    );
    let composed = Parts::of(&compose).unwrap();
    let same = Parts::parse("postgres://loader:throwaway@127.0.0.1:54329/loads").unwrap();
    assert_eq!(same.differing(&composed), None);
    let other = Parts::parse("postgres://loader:other@127.0.0.1:54329/loads").unwrap();
    assert_eq!(other.differing(&composed), Some("password"));
    let port = Parts::parse("postgres://loader:throwaway@127.0.0.1:5432/loads").unwrap();
    assert_eq!(port.differing(&composed), Some("port"));
    assert!(Parts::parse("mysql://loader:throwaway@127.0.0.1:54329/loads").is_none());
    assert!(Parts::of(&Compose::default()).is_err());
}
