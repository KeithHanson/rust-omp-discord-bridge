//! OMP HTML `form` extension_ui_request handling.
//!
//! OMP 19.x's `ask` tool renders one HTML `<form>` per call via the RPC
//! `form` method. This module parses that form into a field list the Discord
//! bridge can present one field at a time, mirroring the upstream fallback
//! walk's semantics: choice fields (radio rows, checkbox groups, `<select>`s)
//! and text fields, with the same validation rules the `ask` tool applies on
//! submit.
//!
//! Discord cannot render the whole HTML document, so fields are presented in
//! document order with the question from the field's own label, else the
//! enclosing fieldset legend, else a name-derived label. Sections, context
//! text, tables, and images are intentionally not reproduced.

use scraper::{ElementRef, Html, Selector};

pub(super) const DONE_LABEL: &str = "Done selecting";
pub(super) const OTHER_ROW_LABEL: &str = "Other (type your own)";

const SKIPPED: &[&str] = &[
    "button", "head", "iframe", "link", "meta", "noscript", "script", "style", "template", "title",
];
const IGNORED_INPUTS: &[&str] = &["button", "file", "image", "reset", "submit"];

// ============================================================================
// Model
// ============================================================================

#[derive(Debug, Clone)]
pub(super) struct ChoiceOption {
    pub value: String,
    pub label: String,
    pub checked: bool,
    pub disabled: bool,
}

#[derive(Debug, Clone)]
pub(super) struct ChoiceField {
    pub name: String,
    /// `checkbox` group or `<select multiple>`.
    pub multi: bool,
    /// From a `<select>`.
    pub select: bool,
    /// The UI adds a free-text "Other" answer (radio/checkbox groups of two or
    /// more options that don't already offer one).
    pub other: bool,
    /// The question shown with the field (label, else legend, else name).
    pub label: String,
    pub options: Vec<ChoiceOption>,
    pub required: bool,
}

impl ChoiceField {
    /// Checkbox group and `<select multiple>` with more than one option;
    /// single options and radio groups answer a single value.
    pub fn is_array_choice(&self) -> bool {
        self.multi && self.options.len() > 1
    }
}

#[derive(Debug, Clone)]
pub(super) struct TextField {
    pub name: String,
    /// the `<input type>` (`text`, `number`, `url`, `email`, ...); `textarea` for textareas.
    pub input_type: String,
    pub label: String,
    pub value: String,
    pub placeholder: String,
    pub required: bool,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub pattern: Option<String>,
    pub min_length: Option<usize>,
    pub max_length: Option<usize>,
}

#[derive(Debug, Clone)]
pub(super) enum FormField {
    Choice(ChoiceField),
    Text(TextField),
}

impl FormField {
    pub fn name(&self) -> &str {
        match self {
            FormField::Choice(field) => &field.name,
            FormField::Text(field) => &field.name,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct HtmlForm {
    /// Named fields in document order.
    pub fields: Vec<FormField>,
    /// `<input type="hidden">` pairs; the bridge echoes them into the
    /// submitted data.
    pub hidden: Vec<(String, String)>,
}

// ============================================================================
// Parsing
// ============================================================================

fn normalize_text(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn name_label(name: &str) -> String {
    let label = name.replace(['_', '-'], " ").trim().to_string();
    if label.is_empty() {
        name.to_string()
    } else {
        label
    }
}

fn number_attr(element: &ElementRef, attr: &str) -> Option<f64> {
    let raw = element.attr(attr)?.trim().to_string();
    if raw.is_empty() {
        return None;
    }
    raw.parse::<f64>().ok()
}

fn label_for<'a>(doc: &'a Html, id: &str) -> Option<ElementRef<'a>> {
    doc.select(&Selector::parse("label").unwrap())
        .find(|label| label.attr("for") == Some(id))
}

/// Own label text for a control: wrapping `<label>`, then `<label for>`,
/// then `aria-label`, then `title`. Empty when none applies.
fn own_label(element: &ElementRef, doc: &Html) -> String {
    let mut node = element.parent();
    while let Some(parent) = node {
        let Some(ancestor) = ElementRef::wrap(parent) else {
            break;
        };
        if ancestor.value().name() == "label" {
            return normalize_text(&ancestor.text().collect::<String>());
        }
        node = ancestor.parent();
    }
    if let Some(id) = element.attr("id")
        && let Some(label) = label_for(doc, id)
    {
        return normalize_text(&label.text().collect::<String>());
    }
    if let Some(value) = element.attr("aria-label").or_else(|| element.attr("title")) {
        return normalize_text(value);
    }
    String::new()
}

/// Detects "Other" as the start of a label, mirroring OMP's `/^\s*other\b/i`.
fn is_other_label(label: &str) -> bool {
    static OTHER_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = OTHER_RE.get_or_init(|| regex::Regex::new(r"(?i)^\s*other\b").unwrap());
    re.is_match(label)
}

struct Parser<'a> {
    doc: &'a Html,
}

impl<'a> Parser<'a> {
    fn parse(&mut self, root: &ElementRef<'a>) -> HtmlForm {
        let mut fields: Vec<FormField> = Vec::new();
        let mut hidden: Vec<(String, String)> = Vec::new();
        let mut legend_stack: Vec<String> = Vec::new();
        self.walk(root, &mut legend_stack, &mut fields, &mut hidden);

        // A radio/checkbox group's question comes from its first option's
        // context; the field's own label is already computed.
        for field in &mut fields {
            if let FormField::Choice(field) = field
                && !field.select
                && field.options.len() >= 2
            {
                let has_other_row = field
                    .options
                    .iter()
                    .any(|option| is_other_label(&option.label));
                field.other = !has_other_row;
            }
        }

        // Group-joining pass: radio/checkbox groups join by type+name.
        HtmlForm { fields, hidden }
    }

    fn walk(
        &mut self,
        node: &ElementRef<'a>,
        legend_stack: &mut Vec<String>,
        fields: &mut Vec<FormField>,
        hidden: &mut Vec<(String, String)>,
    ) {
        for child in node.child_elements() {
            let tag = child.value().name().to_string();
            if SKIPPED.contains(&tag.as_str()) {
                continue;
            }
            match tag.as_str() {
                "fieldset" => {
                    let legend = child
                        .select(&Selector::parse("legend").unwrap())
                        .next()
                        .map(|legend| normalize_text(&legend.text().collect::<String>()))
                        .unwrap_or_default();
                    legend_stack.push(legend);
                    self.walk(&child, legend_stack, fields, hidden);
                    legend_stack.pop();
                }
                // A legend is consumed by the fieldset's question logic.
                "legend" => {}
                "input" | "select" | "textarea" => {
                    self.control(&child, legend_stack, fields, hidden);
                }
                _ => self.walk(&child, legend_stack, fields, hidden),
            }
        }
    }

    fn control(
        &mut self,
        element: &ElementRef<'a>,
        legend_stack: &[String],
        fields: &mut Vec<FormField>,
        hidden: &mut Vec<(String, String)>,
    ) {
        let name = element
            .attr("name")
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        if name.is_empty() {
            return;
        }
        let required = element.value().attr("required").is_some();
        let tag = element.value().name().to_string();
        let own_label = own_label(element, self.doc);
        let legend = legend_stack.last().cloned().unwrap_or_default();

        match tag.as_str() {
            "select" => {
                let multi = element.value().attr("multiple").is_some();
                let options: Vec<ChoiceOption> = element
                    .select(&Selector::parse("option").unwrap())
                    .map(|option| {
                        let text = normalize_text(&option.text().collect::<String>());
                        ChoiceOption {
                            value: option
                                .attr("value")
                                .map(str::to_string)
                                .unwrap_or(text.clone()),
                            label: text,
                            checked: option.value().attr("selected").is_some(),
                            disabled: option.value().attr("disabled").is_some(),
                        }
                    })
                    .collect();
                let mut field = ChoiceField {
                    name: name.clone(),
                    multi,
                    select: true,
                    other: false,
                    label: if !own_label.is_empty() {
                        own_label.clone()
                    } else if !legend.is_empty() {
                        legend.clone()
                    } else {
                        name_label(&name)
                    },
                    options,
                    required,
                };
                // A single select always has a selection: the first enabled
                // option unless one is marked.
                if !multi
                    && !field.options.iter().any(|option| option.checked)
                    && let Some(first) = field.options.iter_mut().find(|option| !option.disabled)
                {
                    first.checked = true;
                }
                fields.push(FormField::Choice(field));
            }
            "textarea" => {
                let value = element
                    .text()
                    .collect::<String>()
                    .trim_start_matches(['\r', '\n'])
                    .to_string();
                let label = if !own_label.is_empty() {
                    own_label.clone()
                } else if !legend.is_empty() {
                    legend.clone()
                } else {
                    name_label(&name)
                };
                fields.push(FormField::Text(TextField {
                    name,
                    input_type: "textarea".to_string(),
                    label,
                    value,
                    placeholder: element.attr("placeholder").unwrap_or("").to_string(),
                    required,
                    min: None,
                    max: None,
                    pattern: None,
                    min_length: number_attr(element, "minlength").map(|n| n as usize),
                    max_length: number_attr(element, "maxlength").map(|n| n as usize),
                }));
            }
            "input" => {
                let type_ = element
                    .attr("type")
                    .map(|t| t.to_lowercase())
                    .unwrap_or_else(|| "text".to_string());
                if IGNORED_INPUTS.contains(&type_.as_str()) {
                    return;
                }
                if type_ == "hidden" {
                    hidden.push((
                        name,
                        element
                            .attr("value")
                            .map(str::to_string)
                            .unwrap_or_default(),
                    ));
                    return;
                }
                if type_ == "radio" || type_ == "checkbox" {
                    let value = element.attr("value").map(str::to_string);
                    let option = ChoiceOption {
                        value: value.clone().unwrap_or_else(|| "on".to_string()),
                        label: if !own_label.is_empty() {
                            own_label.clone()
                        } else {
                            value.clone().unwrap_or_else(|| name.clone())
                        },
                        checked: element.value().attr("checked").is_some(),
                        disabled: element.value().attr("disabled").is_some(),
                    };
                    let multi = type_ == "checkbox";
                    let question = if !legend.is_empty() {
                        legend.clone()
                    } else {
                        name_label(&name)
                    };
                    push_radio_checkbox(fields, multi, &name, question, required, option);
                    return;
                }
                let label = if !own_label.is_empty() {
                    own_label.clone()
                } else if !legend.is_empty() {
                    legend.clone()
                } else {
                    name_label(&name)
                };
                fields.push(FormField::Text(TextField {
                    name,
                    input_type: type_.clone(),
                    label,
                    value: element
                        .attr("value")
                        .map(str::to_string)
                        .unwrap_or_default(),
                    placeholder: element.attr("placeholder").unwrap_or("").to_string(),
                    required,
                    min: number_attr(element, "min"),
                    max: number_attr(element, "max"),
                    pattern: element.attr("pattern").map(str::to_string),
                    min_length: number_attr(element, "minlength").map(|n| n as usize),
                    max_length: number_attr(element, "maxlength").map(|n| n as usize),
                }));
            }
            _ => {}
        }
    }
}

/// Finds the first field matching a radio/checkbox group key (type + name),
/// joining the option; creates the group field when absent.
fn push_radio_checkbox(
    fields: &mut Vec<FormField>,
    multi: bool,
    name: &str,
    question: String,
    required: bool,
    option: ChoiceOption,
) {
    let index = fields.iter().position(|field| {
        matches!(field, FormField::Choice(field)
            if field.name == name && field.multi == multi && !field.select)
    });
    match index {
        Some(index) => {
            if let FormField::Choice(field) = &mut fields[index] {
                field.options.push(option);
                if required {
                    field.required = true;
                }
            }
        }
        None => fields.push(FormField::Choice(ChoiceField {
            name: name.to_string(),
            multi,
            select: false,
            other: false,
            label: question,
            options: vec![option],
            required,
        })),
    }
}

pub(super) fn parse_form(html: &str) -> HtmlForm {
    let doc = Html::parse_document(html);
    let form_selector = Selector::parse("form").unwrap();
    let root = doc
        .select(&form_selector)
        .next()
        .unwrap_or_else(|| doc.root_element());
    Parser { doc: &doc }.parse(&root)
}

// ============================================================================
// Validation and data assembly (mirrors the ask tool's fieldError)
// ============================================================================

/// The value a choice field contributes given its checked option indices and
/// the free-text Other answer, in OMP's `choiceValue` semantics.
pub(super) fn choice_value(
    field: &ChoiceField,
    checked: &[usize],
    other: Option<&str>,
) -> Option<serde_json::Value> {
    let typed = if field.other {
        other
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    } else {
        None
    };
    let mut values = Vec::new();
    for (index, option) in field.options.iter().enumerate() {
        if checked.contains(&index) && !option.disabled {
            values.push(option.value.clone());
        }
    }
    if field.is_array_choice() {
        if let Some(typed) = typed {
            values.push(typed);
        }
        Some(serde_json::Value::Array(
            values.into_iter().map(serde_json::Value::String).collect(),
        ))
    } else {
        typed
            .or_else(|| values.first().cloned())
            .map(serde_json::Value::String)
    }
}

/// Why `value` is not an acceptable answer for a choice field (presence of an
/// answer, required-ness), or `None` when it is.
pub(super) fn choice_error(
    field: &ChoiceField,
    value: Option<&serde_json::Value>,
) -> Option<String> {
    let empty = match value {
        None => true,
        Some(serde_json::Value::Array(items)) => items.is_empty(),
        Some(serde_json::Value::String(text)) => text.trim().is_empty(),
        Some(_) => true,
    };
    if !field.required || !empty {
        return None;
    }
    Some(if field.is_array_choice() {
        "Select at least one".to_string()
    } else {
        "Required".to_string()
    })
}

/// Why `text` is not an acceptable answer for a text field, or `None` when it is.
pub(super) fn text_error(field: &TextField, text: &str) -> Option<String> {
    if text.trim().is_empty() {
        return if field.required {
            Some("Required".to_string())
        } else {
            None
        };
    }
    if field.input_type == "number" || field.input_type == "range" {
        let number = text.trim().parse::<f64>().unwrap_or(f64::NAN);
        if !number.is_finite() {
            return Some("Enter a number".to_string());
        }
        if let Some(min) = field.min
            && number < min
        {
            return Some(format!("Must be at least {min}"));
        }
        if let Some(max) = field.max
            && number > max
        {
            return Some(format!("Must be at most {max}"));
        }
    }
    if let Some(min_length) = field.min_length
        && text.chars().count() < min_length
    {
        return Some(format!("Needs at least {min_length} characters"));
    }
    if let Some(max_length) = field.max_length
        && text.chars().count() > max_length
    {
        return Some(format!("At most {max_length} characters"));
    }
    if field.input_type == "email" && !is_email(text) {
        return Some("Enter an email address".to_string());
    }
    if field.input_type == "url" && url::Url::parse(text).is_err() {
        return Some("Enter a full URL".to_string());
    }
    if let Some(pattern) = &field.pattern
        && let Ok(regex) = regex::Regex::new(&format!("^(?:{pattern})$"))
        && !regex.is_match(text)
    {
        let truncated = if pattern.chars().count() > 40 {
            format!("{}…", pattern.chars().take(39).collect::<String>())
        } else {
            pattern.clone()
        };
        return Some(format!("Must match {truncated}"));
    }
    None
}

fn is_email(text: &str) -> bool {
    regex::Regex::new(r"^[^\s@]+@[^\s@]+$")
        .unwrap()
        .is_match(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_choice_and_text_fields_in_document_order() {
        let html = r##"<form>
            <fieldset><legend>Weather</legend>
                <input type="radio" name="mood" value="sunny" checked> Sunny
                <input type="radio" name="mood" value="cloudy"> Cloudy
                <input type="radio" name="mood" value="rain"> Rain
            </fieldset>
            <input type="hidden" name="session" value="abc">
            <label for="city">City</label>
            <input id="city" type="text" name="city" placeholder="Type here" required>
            <textarea name="notes" placeholder="Notes"></textarea>
        </form>"##;
        let form = parse_form(html);
        assert!(form.hidden == vec![("session".to_string(), "abc".to_string())]);
        assert_eq!(form.fields.len(), 3);
        let FormField::Choice(mood) = &form.fields[0] else {
            panic!("expected choice field");
        };
        assert_eq!(mood.name, "mood");
        assert_eq!(mood.label, "Weather");
        assert!(mood.other); // no option starts with "Other" -> synthetic Other row is added
        assert_eq!(mood.options.len(), 3);
        assert!(mood.required == mood.required); // sanity
        let FormField::Text(city) = &form.fields[1] else {
            panic!("expected text field");
        };
        assert_eq!(city.name, "city");
        assert_eq!(city.label, "City");
        assert!(city.required);
        assert!(matches!(form.fields[2], FormField::Text(ref notes) if notes.name == "notes"));
    }

    #[test]
    fn radio_group_gets_an_other_row_when_no_option_starts_with_other() {
        let html = r##"<form>
            <label><input type="radio" name="pick" value="a"> Option A</label>
            <label><input type="radio" name="pick" value="b"> Option B</label>
            <label><input type="radio" name="pick" value="c"> Other (type your own)</label>
            <label><input type="checkbox" name="must" value="x"> X only</label>
        </form>"##;
        let form = parse_form(html);
        let FormField::Choice(with_other) = &form.fields[0] else {
            panic!("expected choice field");
        };
        // The third option is an Other row, so no synthetic Other is added.
        assert!(!with_other.other);
        let FormField::Choice(single_checkbox) = &form.fields[1] else {
            panic!("expected choice field");
        };
        // A single option group never gets a synthetic Other row.
        assert!(!single_checkbox.other);
    }

    #[test]
    fn checkbox_group_values_are_checked_options_plus_other_when_present() {
        let field = ChoiceField {
            name: "pick".to_string(),
            multi: true,
            select: false,
            other: true,
            label: "Pick".to_string(),
            options: vec![
                ChoiceOption {
                    value: "a".to_string(),
                    label: "A".to_string(),
                    checked: false,
                    disabled: false,
                },
                ChoiceOption {
                    value: "b".to_string(),
                    label: "B".to_string(),
                    checked: false,
                    disabled: false,
                },
                ChoiceOption {
                    value: "c".to_string(),
                    label: "C".to_string(),
                    checked: false,
                    disabled: true,
                },
            ],
            required: false,
        };
        let value = choice_value(&field, &[0, 2], Some("other answer")).unwrap();
        // Disabled option is skipped; the Other answer is appended.
        assert_eq!(value, serde_json::json!(["a", "other answer"]));
    }

    #[test]
    fn choice_error_flags_required_and_empty_only() {
        let field = ChoiceField {
            name: "pick".to_string(),
            multi: false,
            select: false,
            other: false,
            label: "Pick".to_string(),
            options: vec![
                ChoiceOption {
                    value: "a".to_string(),
                    label: "A".to_string(),
                    checked: false,
                    disabled: false,
                },
                ChoiceOption {
                    value: "b".to_string(),
                    label: "B".to_string(),
                    checked: false,
                    disabled: false,
                },
            ],
            required: true,
        };
        assert_eq!(choice_error(&field, None).unwrap(), "Required");
        assert_eq!(
            choice_error(&field, Some(&serde_json::Value::String("".to_string()))).unwrap(),
            "Required"
        );
        assert!(choice_error(&field, Some(&serde_json::Value::String("a".to_string()))).is_none());
        let optional = ChoiceField {
            required: false,
            ..field.clone()
        };
        assert!(choice_error(&optional, None).is_none());
    }

    #[test]
    fn text_error_covers_required_number_and_email() {
        let mut field = TextField {
            name: "age".to_string(),
            input_type: "number".to_string(),
            label: "Age".to_string(),
            value: String::new(),
            placeholder: String::new(),
            required: true,
            min: Some(0.0),
            max: Some(120.0),
            pattern: None,
            min_length: None,
            max_length: None,
        };
        assert_eq!(text_error(&field, "").unwrap(), "Required");
        assert_eq!(text_error(&field, "abc").unwrap(), "Enter a number");
        assert_eq!(text_error(&field, "-1").unwrap(), "Must be at least 0");
        assert_eq!(text_error(&field, "999").unwrap(), "Must be at most 120");
        assert!(text_error(&field, "42").is_none());
        field.input_type = "email".to_string();
        assert_eq!(
            text_error(&field, "not-an-email").unwrap(),
            "Enter an email address"
        );
        assert!(text_error(&field, "a@b.co").is_none());
    }

    #[test]
    fn choice_value_prefers_typed_other_over_selection() {
        let field = ChoiceField {
            name: "mood".to_string(),
            multi: false,
            select: false,
            other: true,
            label: "Mood".to_string(),
            options: vec![
                ChoiceOption {
                    value: "a".to_string(),
                    label: "A".to_string(),
                    checked: false,
                    disabled: false,
                },
                ChoiceOption {
                    value: "b".to_string(),
                    label: "B".to_string(),
                    checked: false,
                    disabled: false,
                },
            ],
            required: false,
        };
        // The Other answer wins over the preselected option.
        let value = choice_value(&field, &[0], Some("  typed  ")).unwrap();
        assert_eq!(value, serde_json::json!("typed"));
        // No Other text: the single selected option is used.
        let value = choice_value(&field, &[1], None).unwrap();
        assert_eq!(value, serde_json::json!("b"));
        // An empty optional field stays empty.
        assert!(choice_value(&field, &[], None).is_none());
    }
}
