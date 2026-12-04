package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

const (
	unstableHeading = "**UNSTABLE**"
	unstableNotice  = "This capability is not part of the spec yet, and may be removed or changed at any point."
)

func stripUnstableNotes(n *node) {
	if n == nil {
		return
	}
	for index, objectMember := range n.members {
		if objectMember.name == "description" && objectMember.value.kind == '"' {
			text := objectMember.value.str
			if rest, ok := strings.CutPrefix(text, unstableHeading); ok {
				text = strings.TrimLeft(rest, "\n")
				if rest, ok := strings.CutPrefix(text, unstableNotice); ok {
					text = strings.TrimLeft(rest, "\n")
				}
			}
			n.members[index].value = &node{kind: '"', str: text}
			continue
		}
		stripUnstableNotes(objectMember.value)
	}
	for _, item := range n.items {
		stripUnstableNotes(item)
	}
}

func markUnstable(m, stable *model) error {
	for _, alias := range m.aliases {
		old := stableAlias(stable, alias.name)
		if old == nil {
			alias.unstable = true
			continue
		}
		if old.base != alias.base || old.typeAlias != alias.typeAlias {
			return fmt.Errorf("type %s changes from %s to %s in the unstable schema", alias.name, old.base, alias.base)
		}
		alias.doc = old.doc
	}
	for _, enum := range m.enums {
		if err := markEnum(enum, stable.enumByName[enum.name]); err != nil {
			return err
		}
	}
	for _, union := range m.unions {
		if err := markUnion(union, stable.unionByName[union.name]); err != nil {
			return err
		}
	}
	for _, structType := range m.structs {
		if err := markStruct(structType, stable.structByName[structType.name]); err != nil {
			return err
		}
	}

	stableOrder(m.aliases, stable.aliases, func(alias *aliasType) string { return alias.name })
	stableOrder(m.enums, stable.enums, func(enum *enumType) string { return enum.name })
	stableOrder(m.unions, stable.unions, func(union *unionType) string { return union.name })
	stableOrder(m.structs, stable.structs, func(structType *structType) string { return structType.name })
	stableMethods := map[string]bool{}
	for _, entry := range stable.methods {
		stableMethods[methodID(entry)] = true
	}
	for _, entry := range m.methods {
		entry.unstable = !stableMethods[methodID(entry)]
		delete(stableMethods, methodID(entry))
	}
	if len(stableMethods) > 0 {
		return fmt.Errorf("method %s is not in the unstable schema", firstKey(stableMethods))
	}
	return nil
}

func stableOrder[T any](items, stableItems []T, name func(T) string) {
	position := map[string]int{}
	for index, item := range stableItems {
		position[name(item)] = index
	}
	rank := func(item T) int {
		if index, ok := position[name(item)]; ok {
			return index
		}
		return len(stableItems)
	}
	slices.SortStableFunc(items, func(a, b T) int { return rank(a) - rank(b) })
}

func firstKey[V any](values map[string]V) string {
	return slices.Sorted(maps.Keys(values))[0]
}

func methodID(entry *method) string {
	kind := "request"
	if entry.notification {
		kind = "notification"
	}
	return entry.side + " " + entry.name + " " + kind + " " + entry.params + " " + entry.result
}

func stableAlias(stable *model, name string) *aliasType {
	for _, alias := range stable.aliases {
		if alias.name == name {
			return alias
		}
	}
	return nil
}

func markEnum(enum, old *enumType) error {
	if old == nil {
		enum.unstable = true
		return nil
	}
	if old.open != enum.open || old.base != enum.base {
		return fmt.Errorf("enum %s changes its kind in the unstable schema", enum.name)
	}
	enum.doc = old.doc
	oldValues := map[string]enumValue{}
	for _, value := range old.values {
		oldValues[value.value] = value
	}
	for index, value := range enum.values {
		oldValue, ok := oldValues[value.value]
		if !ok {
			enum.values[index].unstable = true
			continue
		}
		enum.values[index].doc = oldValue.doc
		delete(oldValues, value.value)
	}
	if len(oldValues) > 0 {
		return fmt.Errorf("enum %s: value %q is not in the unstable schema", enum.name, firstKey(oldValues))
	}
	return nil
}

func markUnion(union, old *unionType) error {
	if old == nil {
		union.unstable = true
		return nil
	}
	if old.open != union.open || old.tagField != union.tagField {
		return fmt.Errorf("union %s changes its kind in the unstable schema", union.name)
	}
	union.doc = old.doc
	oldVariants := map[string]unionVariant{}
	for _, variant := range old.variants {
		oldVariants[variant.tag] = variant
	}
	for index, variant := range union.variants {
		oldVariant, ok := oldVariants[variant.tag]
		if !ok {
			union.variants[index].unstable = true
			continue
		}
		if oldVariant.typeName != variant.typeName {
			return fmt.Errorf("union %s: variant %q changes from %s to %s in the unstable schema", union.name, variant.tag, oldVariant.typeName, variant.typeName)
		}
		delete(oldVariants, variant.tag)
	}
	if len(oldVariants) > 0 {
		return fmt.Errorf("union %s: variant %q is not in the unstable schema", union.name, firstKey(oldVariants))
	}
	if !sameVariantRules(old.other, union.other) {
		return fmt.Errorf("union %s: the fallback variant changes its rules in the unstable schema", union.name)
	}
	return nil
}

func markStruct(structType, old *structType) error {
	if old == nil {

		structType.unstable = true
		return nil
	}
	structType.doc = old.doc
	oldFields := map[string]*field{}
	for _, structField := range old.fields {
		oldFields[structField.jsonName] = structField
	}
	for _, structField := range structType.fields {
		oldField, ok := oldFields[structField.jsonName]
		if !ok {
			structField.unstable = true
			continue
		}
		if oldField.goType != structField.goType || oldField.required != structField.required ||
			oldField.lenient != structField.lenient || oldField.skipInvalid != structField.skipInvalid ||
			oldField.minItems != structField.minItems || oldField.nonNullItems != structField.nonNullItems {
			return fmt.Errorf("field %s.%s changes in the unstable schema", structType.name, structField.jsonName)
		}
		structField.doc = oldField.doc
		delete(oldFields, structField.jsonName)
	}
	if len(oldFields) > 0 {
		return fmt.Errorf("field %s.%s is not in the unstable schema", structType.name, firstKey(oldFields))
	}
	if namesKey(old.forbidden) != namesKey(structType.forbidden) ||
		oneOfKey(old.oneOf) != oneOfKey(structType.oneOf) ||
		dependenciesKey(old.dependencies) != dependenciesKey(structType.dependencies) ||
		old.tagField != structType.tagField || (old.otherVariant == nil) != (structType.otherVariant == nil) {
		return fmt.Errorf("struct %s changes its rules in the unstable schema", structType.name)
	}
	for _, tag := range slices.Sorted(maps.Keys(old.tagVariants)) {
		if !sameVariantRules(old.tagVariants[tag], structType.tagVariants[tag]) {
			return fmt.Errorf("struct %s: variant %q changes its rules in the unstable schema", structType.name, tag)
		}
	}
	if !sameVariantRules(old.otherVariant, structType.otherVariant) {
		return fmt.Errorf("struct %s: the fallback variant changes its rules in the unstable schema", structType.name)
	}
	return nil
}

func sameVariantRules(old, rules *variantRules) bool {
	if old == nil || rules == nil {
		return old == rules
	}
	if namesKey(old.required) != namesKey(rules.required) || oneOfKey(old.oneOf) != oneOfKey(rules.oneOf) {
		return false
	}
	members := map[string]string{}
	for _, member := range rules.members {
		members[member.name] = member.ref.expr
	}
	for _, member := range old.members {
		if expr, ok := members[member.name]; !ok || expr != member.ref.expr {
			return false
		}
	}
	return true
}

func namesKey(names []string) string {
	return strings.Join(slices.Sorted(slices.Values(names)), ",")
}

func oneOfKey(groups []oneOfGroup) string {
	var keys []string
	for _, group := range groups {
		var alternatives []string
		for _, rule := range group {
			alternatives = append(alternatives, rule.defName+"("+namesKey(rule.required)+";"+namesKey(rule.forbidden)+")")
		}
		keys = append(keys, "["+namesKey(alternatives)+"]")
	}
	return namesKey(keys)
}

func dependenciesKey(dependencies []dependency) string {
	var keys []string
	for _, rule := range dependencies {
		keys = append(keys, rule.member+"->"+namesKey(rule.requires))
	}
	return namesKey(keys)
}
