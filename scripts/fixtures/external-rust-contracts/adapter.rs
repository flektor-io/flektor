use flektor_contracts::ports::IdGenerator;

pub struct AdapterIdGenerator;

impl IdGenerator for AdapterIdGenerator {
    fn new_id(&self) -> String {
        String::from("adapter-id")
    }
}

pub fn generated_id(generator: &dyn IdGenerator) -> String {
    generator.new_id()
}
