use crate::codec::Row;
const HEIGHT: usize = 16;
#[derive(Default)]
struct Link {
    row: Row,
    next: [usize; HEIGHT],
}
pub struct Mem {
    nodes: Vec<Link>,
    seed: u64,
}
impl Default for Mem {
    fn default() -> Self {
        Self {
            nodes: vec![Link::default()],
            seed: 7,
        }
    }
}
impl Mem {
    pub fn range<'a>(&'a self, start: &[u8], end: &'a [u8]) -> impl Iterator<Item = &'a Row> {
        let mut i = self.before(start)[0];
        std::iter::from_fn(move || {
            i = self.nodes[i].next[0];
            (i != 0 && self.nodes[i].row.0.as_slice() < end).then(|| &self.nodes[i].row)
        })
        .fuse()
    }
    fn before(&self, key: &[u8]) -> [usize; HEIGHT] {
        let mut path = [0; HEIGHT];
        let mut i = 0;
        for h in (0..HEIGHT).rev() {
            loop {
                let n = self.nodes[i].next[h];
                if n == 0 || self.nodes[n].row.0.as_slice() >= key {
                    break;
                }
                i = n;
            }
            path[h] = i;
        }
        path
    }
    pub fn get(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        let i = self.nodes[self.before(key)[0]].next[0];
        (i != 0 && self.nodes[i].row.0 == key).then(|| &self.nodes[i].row.1)
    }
    pub fn insert(&mut self, row: Row) {
        let path = self.before(&row.0);
        let n = self.nodes[path[0]].next[0];
        if n != 0 && self.nodes[n].row.0 == row.0 {
            self.nodes[n].row = row;
            return;
        }
        self.seed ^= self.seed << 13;
        self.seed ^= self.seed >> 7;
        self.seed ^= self.seed << 17;
        let mut node = Link {
            row,
            ..Default::default()
        };
        for (h, p) in path
            .into_iter()
            .enumerate()
            .take(self.seed.trailing_zeros() as usize + 1)
        {
            node.next[h] = self.nodes[p].next[h];
            self.nodes[p].next[h] = self.nodes.len();
        }
        self.nodes.push(node)
    }
    pub fn iter(&self) -> impl Iterator<Item = &Row> {
        let mut i = 0;
        std::iter::from_fn(move || {
            i = self.nodes[i].next[0];
            (i != 0).then(|| &self.nodes[i].row)
        })
        .fuse()
    }
}
