use crate::utils::read_records;
use anyhow::Result;
use std::collections::HashMap;

pub struct SubjectIndex {
    subjects: HashMap<String, Vec<String>>,
    record_to_subject: HashMap<String, String>,
}

impl SubjectIndex {
    pub fn from_records_file(path: &str) -> Result<Self> {
        // This will auto-download the file if it's missing.
        let subjects = read_records(path)?;

        let mut record_to_subject = HashMap::new();
        for (subj, recs) in &subjects {
            for rec in recs {
                record_to_subject.insert(rec.clone(), subj.clone());
            }
        }

        Ok(Self {
            subjects,
            record_to_subject,
        })
    }

    pub fn subjects_map(&self) -> &HashMap<String, Vec<String>> {
        &self.subjects
    }

    pub fn all_records(&self) -> Vec<String> {
        let mut all_records = Vec::new();
        for recs in self.subjects.values() {
            for r in recs {
                all_records.push(r.clone());
            }
        }
        all_records
    }

    pub fn subject_for_record(&self, rec: &str) -> Option<&String> {
        self.record_to_subject.get(rec)
    }

    pub fn records_for_subject(&self, subj: &str) -> Option<&Vec<String>> {
        self.subjects.get(subj)
    }
}
