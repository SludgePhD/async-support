/// Makes an `fn` item `const` if `cfg(loom)` is disabled.
///
/// `maybe_const! {}`
#[cfg(not(loom))]
macro_rules! maybe_const {
    (
        $( #[$attr:meta] )*
        $v:vis [const] fn $name:ident $($rest:tt)*
    ) => {
        $( #[$attr] )*
        $v const fn $name $($rest)*
    };
}

#[cfg(loom)]
macro_rules! maybe_const {
    (
        $( #[$attr:meta] )*
        $v:vis [const] fn $name:ident $($rest:tt)*
    ) => {
        $( #[$attr] )*
        $v fn $name $($rest)*
    };
}

macro_rules! hit {
    ($label:ident) => {
        #[cfg(test)]
        ::cov_mark::hit!($label);
    };
}

/// Asserts, at compile-time, that an expression implements, or does not implement, a set of traits.
macro_rules! expr_is {
    ($e:expr, $($rest:tt)+) => {
        munch_bounds!(
            input: [ $($rest)+ ],
            pos_bounds: [],
            neg_bounds: [],
            pos_eval: let _ = Impls($e), //~ E0277
            neg_eval: <_ as Ambig<_>>::__maybe_ambig(&$e), //~ E0283
        );
    };
}

/// Asserts, at compile-time, that a type implements, or does not implement, a set of traits.
macro_rules! type_is {
    ($t:ty, $($rest:tt)+) => {
        munch_bounds!(
            input: [ $($rest)+ ],
            pos_bounds: [],
            neg_bounds: [],
            pos_eval: let _: Impls<$t> = todo!(), //~ E0277
            neg_eval: <$t as Ambig<_>>::__maybe_ambig(todo!()),
        );
    };
}

macro_rules! munch_bounds {
    (
        input: [], // base case
        pos_bounds: [ $($pos_bounds:ident,)* ],
        neg_bounds: [ $($neg_bounds:ident,)* ],
        pos_eval: $pos_eval:stmt,
        neg_eval: $neg_eval:stmt,
    ) => {
        #[allow(warnings)]
        const _: () = {
            fn f() {
                struct Impls<T: $($pos_bounds + )*>(T);
                $pos_eval;

                trait Ambig<T> {
                    fn __maybe_ambig(&self) {}
                }
                impl<T: ?Sized> Ambig<()> for T {}
                $({
                    struct Invalid;
                    impl<T: ?Sized + $neg_bounds> Ambig<Invalid> for T {}
                })*

                $neg_eval;
            }
        };
    };
    (
        input: [ ! $trait:ident $(+ $($rest:tt)*)? ],
        pos_bounds: [ $($pos_bounds:ident,)* ],
        neg_bounds: [ $($neg_bounds:ident,)* ],
        pos_eval: $pos_eval:stmt,
        neg_eval: $neg_eval:stmt,
    ) => {
        munch_bounds!(
            input: [ $($($rest)*)? ],
            pos_bounds: [ $($pos_bounds,)* ],
            neg_bounds: [ $($neg_bounds,)* $trait, ],
            pos_eval: $pos_eval,
            neg_eval: $neg_eval,
        );
    };
    (
        input: [ $trait:ident $(+ $($rest:tt)*)? ],
        pos_bounds: [ $($pos_bounds:ident,)* ],
        neg_bounds: [ $($neg_bounds:ident,)* ],
        pos_eval: $pos_eval:stmt,
        neg_eval: $neg_eval:stmt,
    ) => {
        munch_bounds!(
            input: [ $($($rest)*)? ],
            pos_bounds: [ $($pos_bounds,)* $trait, ],
            neg_bounds: [ $($neg_bounds,)* ],
            pos_eval: $pos_eval,
            neg_eval: $neg_eval,
        );
    };
}

#[cfg(test)]
mod tests {
    #[test]
    fn smoke_type_expr_is() {
        type_is!(String, Clone + !Copy);
        expr_is!(String::new(), Clone + !Copy);
    }

    #[test]
    #[cfg(compile_fail)]
    fn error_not_impld() {
        type_is!(String, Clone + Copy);
        expr_is!(String::new(), Clone + Copy); //~ E0277
    }

    #[test]
    #[cfg(compile_fail)]
    fn error_is_impld() {
        type_is!(String, !Clone + !Copy); //~ E0283
        expr_is!(String::new(), !Clone + !Copy);
    }
}
