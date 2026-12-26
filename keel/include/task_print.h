#pragma once

#include "keel.pb.h"
#include "task_record.h"

#include <string>

keel::TaskStatus statusFromString(const std::string& status);
std::string statusToString(keel::TaskStatus status);
void fillProtoTask(const TaskRecord& record, keel::Task* task);
void fillProtoWorker(const WorkerRecord& record, keel::WorkerInfo* worker);
void fillProtoEvent(const EventRecord& record, keel::Event* event);
void printTask(const keel::Task& task);
