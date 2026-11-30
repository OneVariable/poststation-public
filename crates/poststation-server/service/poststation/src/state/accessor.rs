use std::marker::PhantomData;

use fjall::{ReadTransaction, TransactionalPartitionHandle, WriteTransaction};
use postcard_rpc::Key;
use postcard_schema::schema::owned::OwnedNamedType;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

pub struct Accessor<'a, K, V> {
    pub(super) partition: &'a TransactionalPartitionHandle,
    pub(super) kpd: PhantomData<fn() -> K>,
    pub(super) vpd: PhantomData<fn() -> V>,
}

impl<K, V> Accessor<'_, K, V>
where
    K: Serialize + DeserializeOwned,
    V: Serialize + DeserializeOwned,
{
    pub fn remove(&self, txn: &mut WriteTransaction, k: K) {
        let key = postcard::to_stdvec(&k).unwrap();
        txn.remove(self.partition, key);
    }

    pub fn remove_all(&self, txn: &mut WriteTransaction) {
        let existing = txn
            .keys(self.partition)
            .filter_map(Result::ok)
            .collect::<Vec<_>>();

        for k in existing {
            txn.remove(self.partition, k);
        }
    }

    pub fn filter_update_vals<F>(&self, txn: &mut WriteTransaction, mut f: F)
    where
        F: FnMut(&mut V) -> bool,
    {
        let mut updates = vec![];
        for (k, v) in txn.iter(self.partition).filter_map(Result::ok) {
            let mut val = postcard::from_bytes::<V>(&v).unwrap();
            if f(&mut val) {
                let val = postcard::to_stdvec(&val).unwrap();
                updates.push((k, val));
            }
        }
        for (k, val) in updates {
            txn.insert(self.partition, k, val);
        }
    }

    pub fn insert(&self, txn: &mut WriteTransaction, k: K, v: V) {
        let key = postcard::to_stdvec(&k).unwrap();
        let val = postcard::to_stdvec(&v).unwrap();
        txn.insert(self.partition, key, val);
    }

    pub fn update<F>(&self, txn: &mut WriteTransaction, k: &K, mut f: F)
    where
        F: FnMut(&mut V),
    {
        let key = postcard::to_stdvec(k).unwrap();
        let v = txn.get(self.partition, &key).unwrap().unwrap();
        let mut val = postcard::from_bytes::<V>(&v).unwrap();
        f(&mut val);
        let v = postcard::to_stdvec(&val).unwrap();
        txn.insert(self.partition, key, v);
    }

    pub fn find<F>(&self, txn: &mut WriteTransaction, f: F) -> Option<(K, V)>
    where
        F: FnMut(&(K, V)) -> bool,
    {
        txn.iter(self.partition)
            .filter_map(Result::ok)
            .map(|(k, v)| {
                let key = postcard::from_bytes::<K>(&k).unwrap();
                let val = postcard::from_bytes::<V>(&v).unwrap();
                (key, val)
            })
            .find(f)
    }

    pub fn get(&self, txn: &ReadTransaction, k: &K) -> Option<V> {
        let key = postcard::to_stdvec(k).unwrap();
        txn.get(self.partition, key)
            .unwrap()
            .map(|v| postcard::from_bytes(&v).unwrap())
    }

    pub fn get_mut(&self, txn: &mut WriteTransaction, k: &K) -> Option<V> {
        let key = postcard::to_stdvec(k).unwrap();
        txn.get(self.partition, key)
            .unwrap()
            .map(|v| postcard::from_bytes(&v).unwrap())
    }

    pub fn get_mut_latest(&self, txn: &mut WriteTransaction) -> Option<V> {
        txn.last_key_value(self.partition)
            .unwrap()
            .map(|kv| postcard::from_bytes(&kv.1).unwrap())
    }

    pub fn collect_all(&self, txn: &ReadTransaction) -> Vec<(K, V)> {
        txn.iter(self.partition)
            .filter_map(Result::ok)
            .map(|(k, v)| {
                let key = postcard::from_bytes::<K>(&k).unwrap();
                let val = postcard::from_bytes::<V>(&v).unwrap();
                (key, val)
            })
            .collect()
    }

    #[allow(dead_code)]
    pub fn collect_last_n(&self, txn: &ReadTransaction, n: usize) -> Vec<(K, V)> {
        txn.iter(self.partition)
            .rev()
            .filter_map(Result::ok)
            .map(|(k, v)| {
                let key = postcard::from_bytes::<K>(&k).unwrap();
                let val = postcard::from_bytes::<V>(&v).unwrap();
                (key, val)
            })
            .take(n)
            .collect()
    }

    pub fn collect_n_range_forward(
        &self,
        txn: &ReadTransaction,
        start: &[u8],
        end: &[u8],
        n: usize,
    ) -> Vec<(K, V)> {
        txn.range(self.partition, start..end)
            .filter_map(Result::ok)
            .filter_map(|(k, v)| {
                if k == start {
                    return None;
                }
                let key = postcard::from_bytes::<K>(&k).unwrap();
                let val = postcard::from_bytes::<V>(&v).unwrap();
                Some((key, val))
            })
            .take(n)
            .collect()
    }

    pub fn collect_n_range_backwards(
        &self,
        txn: &ReadTransaction,
        start: &[u8],
        end: &[u8],
        n: usize,
    ) -> Vec<(K, V)> {
        txn.range(self.partition, start..end)
            .rev()
            .filter_map(Result::ok)
            .filter_map(|(k, v)| {
                if k == start {
                    return None;
                }
                let key = postcard::from_bytes::<K>(&k).unwrap();
                let val = postcard::from_bytes::<V>(&v).unwrap();
                Some((key, val))
            })
            .take(n)
            .collect()
    }

    pub fn collect_last_n_prefix(
        &self,
        txn: &ReadTransaction,
        prefix: &[u8],
        n: usize,
    ) -> Vec<(K, V)> {
        txn.prefix(self.partition, prefix)
            .rev()
            .filter_map(Result::ok)
            .map(|(k, v)| {
                let key = postcard::from_bytes::<K>(&k).unwrap();
                let val = postcard::from_bytes::<V>(&v).unwrap();
                (key, val)
            })
            .take(n)
            .collect()
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Hash, Debug, Clone)]
pub struct PartitionData {
    pub name: String,
    pub key_key: Key,
    pub val_key: Key,
    pub key_ty: OwnedNamedType,
    pub val_ty: OwnedNamedType,
}

impl super::AccessTable {}

/// TODO: For schema evolution detection, we could:
///
/// 1. Use something like `hash(stringify!($part)) + hash(Key::SCHEMA) + hash(Val::SCHEMA)` as
///    the partition name
/// 2. Have a partition that just contain all of the schemas
/// 3. At startup, check if the partition list is either EMPTY, or EXACTLY our list of partitions
///     * We could warn on schema mismatch, and maybe do some kind of backup + reset or validation
///     * We could just panic and make the user purge the old data
///     * We could let users provide a set of transcode S -> S' functions, and if possible then
///       rewrite and remove, returning OK if it was all successful
///
/// TODO: Make the generated item a sub-struct instead of the whole struct
#[macro_export]
macro_rules! devices_maker {
    (
           | Partition   | KeyTy      | ValTy      | ConfigFn        |
           | $(-)*       | $(-)*      | $(-)*      | $(-)*           |
        $( | $part:ident | $key_ty:ty | $val_ty:ty | $configfn:ident |)*) => {

            impl AccessTable {
                fn new_inner(keyspace: &fjall::TransactionalKeyspace, sto_config: &Storage) -> Self {
                    {
                        $(
                            let _: fn(&Storage) -> PartitionCreateOptions = $configfn;
                        )*
                    }
                    Self {
                        metadata: keyspace.open_partition("metadata", Default::default()).unwrap(),
                        $(
                            $part: keyspace.open_partition(stringify!($part), $configfn(sto_config)).unwrap(),
                        )*
                    }
                }

                fn metadata_report(&self) -> HashSet<$crate::state::accessor::PartitionData> {
                    let mut set = HashSet::new();
                    $(
                        set.insert($crate::state::accessor::PartitionData {
                            name: stringify!($part).to_string(),
                            key_key: postcard_rpc::Key::for_path::<$key_ty>(stringify!($part)),
                            val_key: postcard_rpc::Key::for_path::<$val_ty>(stringify!($part)),
                            key_ty: <$key_ty as postcard_schema::Schema>::SCHEMA.into(),
                            val_ty: <$val_ty as postcard_schema::Schema>::SCHEMA.into(),
                        });
                    )*
                    set
                }

                $(
                    #[allow(dead_code)]
                    fn $part(&self) -> Accessor<'_, $key_ty, $val_ty> {
                        Accessor {
                            partition: &self.$part,
                            kpd: PhantomData,
                            vpd: PhantomData,
                        }
                    }
                )*
            }

            pub struct AccessTable {
                pub(super) metadata: TransactionalPartitionHandle,
                $(
                    pub(super) $part: TransactionalPartitionHandle,
                )*
            }
    };
}
