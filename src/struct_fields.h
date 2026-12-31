// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Lets a scan read the fields of structs that the stage above it asks for as columns of their own, where the scan can do
// that (ScanPlan::WithFields). A query then reads no other field of the struct, and a condition on a field can leave out row
// groups and pages like one on a column.
void ReadFieldsAlone(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
