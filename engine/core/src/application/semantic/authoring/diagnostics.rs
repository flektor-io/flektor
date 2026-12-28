use super::AuthoringDiagnostic;

impl AuthoringDiagnostic {
    /// Returns the stable remediation guidance for a diagnostic code, when available.
    #[doc(hidden)]
    pub fn suggestion(code: &str) -> Option<&'static str> {
        match code {
            "classified_data_to_cache_key" => Some(
                "Remove classified references from cache keys because they must not define cache identity.",
            ),
            "classified_data_to_failure_message" => {
                Some("Use a fixed failure message that does not include classified workflow data.")
            }
            "classified_data_to_http_request" => {
                Some("Review whether this HTTP request should receive classified workflow data.")
            }
            "classified_data_to_publish_event" => Some(
                "Remove classified fields from the published event or review downstream access controls.",
            ),
            "classified_data_to_trace_all" => Some(
                "Disable trace capture-all for classified values or configure an explicit redacted capture policy.",
            ),
            "classified_data_to_workflow_output" => Some(
                "Remove classified fields from the workflow response unless the caller is authorized to receive them.",
            ),
            "defer_fan_out_limit_exceeded" => {
                Some("Remove excess defers or raise workflow.maxFanOut within its supported limit.")
            }
            "decision_table_without_default" => {
                Some("Add a non-favorable default outcome to the decision-table node.")
            }
            "document_too_deep" => {
                Some("Reduce document nesting to the configured JSON depth limit.")
            }
            "document_too_large" => Some("Reduce the document size to the configured byte limit."),
            "duplicate_const" => Some("Give each const value a unique name."),
            "duplicate_defer_id" => Some("Assign each defer a unique id."),
            "duplicate_edge" => {
                Some("Remove the duplicate edge or change its endpoint or condition.")
            }
            "duplicate_failure_edge_default" => {
                Some("Keep one unfiltered failed-outcome default edge per source node.")
            }
            "duplicate_include_section" => Some("List each include section once."),
            "event_catalog_limit_exceeded" => {
                Some("Reduce the event catalog to the supported number of entries.")
            }
            "event_name_mismatch" => Some("Make the event definition name match its catalog key."),
            "duplicate_included_const" => {
                Some("Rename the local or included const so each name is unique.")
            }
            "duplicate_included_retry_profile" => {
                Some("Rename the local or included retry profile so each name is unique.")
            }
            "duplicate_included_sensitive_data" => {
                Some("List each sensitive-data name once across the includes.")
            }
            "duplicate_let" => Some("Give each let binding a unique name."),
            "duplicate_node_id" => Some("Assign each node a unique id."),
            "duplicate_message_handler" => Some("Give each message handler a unique name."),
            "dynamic_destination" => Some(
                "Use a literal destination or review the dynamic host against the egress policy.",
            ),
            "edge_leaf_invalid" => Some("Use a node endpoint or a supported endpoint combinator."),
            "error_filter_on_non_failure_edge" => {
                Some("Attach error filters only to edges routed on failed outcomes.")
            }
            "fragment_expansion_failed" => {
                Some("Correct the fragment nodes and edges so the fragment can be expanded.")
            }
            "fragment_input_invalid" => {
                Some("Provide fragment inputs that satisfy the fragment parameter schema.")
            }
            "fragment_operation_conflict" => {
                Some("Use core.fragment only for nodes that reference a declared fragment.")
            }
            "forbidden_reference" => {
                Some("Use a reference root allowed by the trigger expression profile.")
            }
            "external_call_in_loop" => {
                Some("Add bounded concurrency, batching, or a result-cache policy to the loop.")
            }
            "favorable_route_on_nullable_equality" => Some(
                "Enable strict null comparisons or guard the reference with an explicit null check.",
            ),
            "favorable_route_without_failure_path" => {
                Some("Route external-operation failures to a non-favorable decision terminal.")
            }
            "favorable_unconditional_route" => Some(
                "Add a predicate that requires the decision inputs before reaching the favorable terminal.",
            ),
            "guardrail_allow_requires_advisory" => Some(
                "Use workflow.guardrails.suppressions with a recorded reason for this diagnostic.",
            ),
            "guardrail_suppression_invalid" => {
                Some("Use a known diagnostic code, a node or path target, and a non-empty reason.")
            }
            "http_edges_incomplete" => Some("Add an edge for every supported HTTP outcome."),
            "http_error_handler_matches_success" => {
                Some("Route the HTTP success outcome to a node that handles success.")
            }
            "invalid_body_step" => Some(
                "Write each body step as an object with a string id, an operation, and an input.",
            ),
            "invalid_compensation" => Some("Set compensateWith to a non-empty node id."),
            "invalid_const" => Some("Use a supported const name and JSON value."),
            "invalid_defer" => {
                Some("Correct the defer target, run condition, and idempotency expression.")
            }
            "invalid_defer_fan_out" => {
                Some("Set workflow.maxFanOut to an integer within the supported range.")
            }
            "invalid_document" => {
                Some("Correct the document field identified by the diagnostic reference.")
            }
            "invalid_error_filter" => {
                Some("Add at least one non-empty supported error filter value.")
            }
            "invalid_event_catalog_component" => {
                Some("Use a valid event catalog revision or event name.")
            }
            "invalid_export" => {
                Some("Export a value from an existing node using a supported export shape.")
            }
            "invalid_include" => {
                Some("Set a non-empty include reference and select supported sections.")
            }
            "invalid_let_edge_expansion" => Some(
                "Use a node id or supported endpoint instead of a let value that is not an endpoint.",
            ),
            "invalid_json" => Some("Replace the input with a valid JSON document."),
            "invalid_let" => Some("Use a valid let name and a supported expression."),
            "invalid_message_handler" => {
                Some("Correct the message handler name, kind, and schema.")
            }
            "invalid_named_queue" => Some("Use a valid, non-empty queue name."),
            "invalid_node_dispatch" => {
                Some("Correct the node dispatch policy to a supported value.")
            }
            "invalid_retry_profile" => {
                Some("Set a non-empty profile name and a positive attempt count.")
            }
            "invalid_signal_handler_node" => {
                Some("Point the signal handler to an existing wait_event node.")
            }
            "invalid_tool_pin" => {
                Some("Use the same tool name as the map key and provide a valid pinned version.")
            }
            "invalid_workflow_timeout" => {
                Some("Set workflow.timeoutMs within its supported positive timer range.")
            }
            "invalid_weight" => Some("Set a positive weight within the supported numeric range."),
            "invalid_worker_selector" => {
                Some("Correct the worker selector fields and use supported values.")
            }
            "literal_credential" => Some(
                "Resolve the credential through a secret handle instead of embedding it in the workflow.",
            ),
            "match_without_default" => {
                Some("Add a non-favorable default branch to the match node.")
            }
            "message_handler_limit_exceeded" => {
                Some("Reduce the number of message handlers to the supported limit.")
            }
            "missing_entry" => Some("Add at least one existing node id to workflow.entry."),
            "missing_node_id" => Some("Set nodes[].id to a non-empty identifier."),
            "missing_operation" => Some("Set nodes[].operation to a supported operation name."),
            "missing_event_catalog" => Some("Declare eventCatalog with the event name and schema."),
            "missing_workflow_id" => Some("Set workflow.id to a non-empty identifier."),
            "nested_fragment" => {
                Some("Reference fragments from workflow nodes instead of nesting fragments.")
            }
            "out_overlap" => Some("Make the output conditions mutually exclusive."),
            "terminal_overlap" => Some("Make terminal outcome conditions mutually exclusive."),
            "too_many_edges" => Some("Reduce the edge count to the configured document limit."),
            "too_many_nodes" => Some("Reduce the node count to the configured document limit."),
            "triggers_removed" => Some("Move invocation triggers to workflow.invocationTriggers."),
            "sql_statement_from_expression" => {
                Some("Keep the SQL statement static and pass changing values as bound parameters.")
            }
            "uncached_subject_call" => {
                Some("Add a result-cache policy keyed by the stable subject identity.")
            }
            "unknown_edge_endpoint" => Some("Use an endpoint that names an existing node."),
            "unknown_entry" => Some("Choose an existing node id for workflow.entry."),
            "unknown_event" => {
                Some("Declare the event in eventCatalog or use a reserved event name.")
            }
            "unknown_guardrail_rule_set" => {
                Some("Select a published workflow guardrail rule-set version.")
            }
            "unknown_export_node" => Some("Set the export source to an existing node id."),
            "unknown_fragment" => Some("Declare the referenced fragment or correct its name."),
            "unknown_include" => {
                Some("Resolve the include reference or remove the unavailable include.")
            }
            "unknown_let" => Some("Declare the referenced let binding before using it."),
            "unknown_retry_profile" => {
                Some("Declare the retry profile or select an existing profile name.")
            }
            "unsupported_api_version" => Some("Use apiVersion 1.0.x."),
            "unsupported_event_schema" => {
                Some("Use the supported JSON Schema profile for event payloads.")
            }
            "weighted_bare_leaf" => Some("Assign a weight to each weighted edge leaf."),
            "weighted_incomplete" => {
                Some("Set a positive weight for every outcome in the weighted selection.")
            }
            "weighted_mixed_with_when" => {
                Some("Use weighted selection or when conditions for the edge group.")
            }
            "weighted_on_non_menu" => {
                Some("Use weighted edges on a supported menu or choice node.")
            }
            "weighted_sum_overflow" => {
                Some("Reduce edge weights so their total fits the supported integer range.")
            }
            "let_forward_reference" => {
                Some("Declare the referenced let binding before the binding that uses it.")
            }
            _ => None,
        }
    }
}
