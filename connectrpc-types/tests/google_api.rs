//! Tests for `google.api` types and extensions.

use buffa::{Message, MessageName};
use connectrpc_types::google::api::{
    http_rule, FieldBehavior, FieldInfo, HttpRule, ResourceDescriptor, ResourceReference,
    FIELD_BEHAVIOR, FIELD_INFO, HTTP, RESOURCE, RESOURCE_DEFINITION, RESOURCE_REFERENCE,
};

#[test]
fn names_match_the_proto_package() {
    assert_eq!(
        ResourceDescriptor::FULL_NAME,
        "google.api.ResourceDescriptor"
    );
    assert_eq!(ResourceReference::FULL_NAME, "google.api.ResourceReference");
    assert_eq!(FieldInfo::FULL_NAME, "google.api.FieldInfo");
    assert_eq!(HttpRule::FULL_NAME, "google.api.HttpRule");
}

#[test]
fn resource_descriptor_round_trips_on_the_wire() {
    let descriptor = ResourceDescriptor {
        r#type: "library.googleapis.com/Book".to_owned(),
        pattern: vec!["shelves/{shelf}/books/{book}".to_owned()],
        singular: "book".to_owned(),
        plural: "books".to_owned(),
        ..Default::default()
    };

    let decoded = ResourceDescriptor::decode_from_slice(&descriptor.encode_to_vec())
        .expect("decode ResourceDescriptor");
    assert_eq!(decoded, descriptor);
}

#[test]
fn http_rule_round_trips_on_the_wire() {
    let rule = HttpRule {
        pattern: Some(http_rule::Pattern::Get(
            "/v1/{name=shelves/*/books/*}".to_owned(),
        )),
        ..Default::default()
    };

    let decoded = HttpRule::decode_from_slice(&rule.encode_to_vec()).expect("decode HttpRule");
    assert_eq!(decoded, rule);
}

#[test]
fn field_behavior_enum_values_exist() {
    assert_eq!(FieldBehavior::FIELD_BEHAVIOR_UNSPECIFIED as i32, 0);
    assert_eq!(FieldBehavior::REQUIRED as i32, 2);
    assert_eq!(FieldBehavior::OUTPUT_ONLY as i32, 3);
    assert_eq!(FieldBehavior::INPUT_ONLY as i32, 4);
    assert_eq!(FieldBehavior::IMMUTABLE as i32, 5);
}

#[test]
fn extension_descriptors_match_their_extendees() {
    assert_eq!(HTTP.extendee(), "google.protobuf.MethodOptions");
    assert_eq!(FIELD_BEHAVIOR.extendee(), "google.protobuf.FieldOptions");
    assert_eq!(FIELD_INFO.extendee(), "google.protobuf.FieldOptions");
    assert_eq!(RESOURCE.extendee(), "google.protobuf.MessageOptions");
    assert_eq!(
        RESOURCE_REFERENCE.extendee(),
        "google.protobuf.FieldOptions"
    );
    assert_eq!(
        RESOURCE_DEFINITION.extendee(),
        "google.protobuf.FileOptions"
    );
}

#[cfg(feature = "views")]
#[test]
fn resource_descriptor_decodes_as_a_borrowing_view() {
    use buffa::view::MessageView;
    use connectrpc_types::google::api::ResourceDescriptorView;

    let descriptor = ResourceDescriptor {
        r#type: "library.googleapis.com/Book".to_owned(),
        pattern: vec!["shelves/{shelf}/books/{book}".to_owned()],
        ..Default::default()
    };
    let bytes = descriptor.encode_to_vec();

    let view = ResourceDescriptorView::decode_view(&bytes).expect("decode ResourceDescriptorView");
    assert_eq!(view.r#type, "library.googleapis.com/Book");
    assert_eq!(view.pattern.len(), 1);
    assert_eq!(view.to_owned_message().expect("view to owned"), descriptor);
}

#[test]
fn paths_match_what_extern_path_codegen_emits() {
    use connectrpc_types::google::api;

    fn named<T>() {}
    named::<api::HttpRule>();
    named::<api::FieldBehavior>();
    named::<api::FieldInfo>();
    named::<api::ResourceDescriptor>();
    named::<api::ResourceReference>();
    #[cfg(feature = "views")]
    {
        named::<api::__buffa::view::HttpRuleView<'static>>();
        named::<api::__buffa::view::FieldInfoView<'static>>();
        named::<api::__buffa::view::ResourceDescriptorView<'static>>();
    }
}
