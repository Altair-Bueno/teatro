//! Tuples that grow by one value at a time, as the hosts of the subscribers
//! of a [`TopicBuilder`](crate::TopicBuilder) do.

/// A tuple of up to seven values that takes one more at its end.
pub trait Append<X> {
    /// The tuple with `X` at its end.
    type Appended;

    /// Put `x` at the end of the tuple.
    fn append(self, x: X) -> Self::Appended;
}

/// A tuple of up to eight values that takes one more at its start, or `()`,
/// which becomes that value alone.
pub trait Prepend<X> {
    /// `X` alone, or the tuple with `X` at its start.
    type Prepended;

    /// Put `x` at the start of the tuple.
    fn prepend(self, x: X) -> Self::Prepended;
}

impl<X> Prepend<X> for () {
    type Prepended = X;

    fn prepend(self, x: X) -> X {
        x
    }
}

macro_rules! append {
    ($(($ty:ident $value:ident))*) => {
        impl<$($ty,)* X> Append<X> for ($($ty,)*) {
            type Appended = ($($ty,)* X,);

            fn append(self, x: X) -> Self::Appended {
                let ($($value,)*) = self;
                ($($value,)* x,)
            }
        }
    };
}

macro_rules! prepend {
    ($(($ty:ident $value:ident))*) => {
        impl<$($ty,)* X> Prepend<X> for ($($ty,)*) {
            type Prepended = (X, $($ty,)*);

            fn prepend(self, x: X) -> Self::Prepended {
                let ($($value,)*) = self;
                (x, $($value,)*)
            }
        }
    };
}

append!();
append!((A a));
append!((A a) (B b));
append!((A a) (B b) (C c));
append!((A a) (B b) (C c) (D d));
append!((A a) (B b) (C c) (D d) (E e));
append!((A a) (B b) (C c) (D d) (E e) (F f));
append!((A a) (B b) (C c) (D d) (E e) (F f) (G g));

prepend!((A a));
prepend!((A a) (B b));
prepend!((A a) (B b) (C c));
prepend!((A a) (B b) (C c) (D d));
prepend!((A a) (B b) (C c) (D d) (E e));
prepend!((A a) (B b) (C c) (D d) (E e) (F f));
prepend!((A a) (B b) (C c) (D d) (E e) (F f) (G g));
prepend!((A a) (B b) (C c) (D d) (E e) (F f) (G g) (H h));
