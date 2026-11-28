use beyond_pg_kernels::start::{StartKind, plan};

#[test]
fn a_cold_start_and_a_promotion_reset_the_role_and_nothing_else_does() {
    assert!(plan(StartKind::Cold).post_start && plan(StartKind::Cold).reset_role);
    let promoted = plan(StartKind::Promotion);
    assert!(promoted.reset_role && !promoted.post_start);
    for kind in [StartKind::Replica, StartKind::Successor] {
        let p = plan(kind);
        assert!(!p.reset_role && !p.post_start);
    }
}
